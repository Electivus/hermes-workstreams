"""work_start's note when Hermes doesn't confirm a Desktop Project for the new chat's folder.

The workstream's own ``session.create`` reply says it, in the profile that chat opened in: ``info.project``
(``CanonicalSnapshotInfo``), which Hermes looks up from the session's cwd. A null or missing value is no
confirmation, so the start gets a note; a confirmed Project gets none. The plugin makes no call for it and the start
goes on as before either way. Real git in temp repos; the gateway is the fake (``FakeGateway.projects``)."""

from __future__ import annotations

import copy
import json
import subprocess
from pathlib import Path

import pytest
import test_profiles
from test_profiles import _key

from hermes_workstreams.gateway_client import GatewayError
from hermes_workstreams.tools import Tools

COORD = "local-coord"
NOTE = "Hermes did not confirm a Desktop Project"
REF = {"id": "p1", "slug": "repo", "name": "repo", "primary_path": None}
world = test_profiles.world  # two profiles of one root, each with its own fake gateway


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
    return repo.resolve()


def _start(rt, cwd: Path, **extra) -> dict:
    args = {"title": "Fix login bug", "instructions": "Find and fix it.", "cwd": str(cwd), **extra}
    return json.loads(Tools(lambda: rt, lambda: "").work_start(args, session_id=COORD))


def _project_notes(out: dict) -> list[str]:
    return [n for n in out.get("notes", []) if NOTE in n]


def test_a_confirmed_project_gives_no_note_and_the_start_is_unchanged(rt, fake_gateway, repo):
    fake_gateway.projects[str(repo)] = dict(REF)
    seeded = copy.deepcopy(fake_gateway.projects)
    out = _start(rt, repo, worktree=True)
    assert out["ok"], out
    ws = rt.store.get("W1")
    [chat] = [kw for name, kw in fake_gateway.calls if name == "create_session" and not kw.get("hidden")]
    assert chat["cwd"] == ws.worktree and Path(ws.worktree).parent == repo / ".worktrees"
    assert not _project_notes(out)
    [note] = out["notes"]
    assert "--delete-branch" in note
    assert fake_gateway.names() == ["create_session", "mutate", "create_session", "submit"]
    assert fake_gateway.projects == seeded


def test_an_unconfirmed_project_is_one_note_on_a_start_that_goes_on_as_before(rt, fake_gateway, repo):
    out = _start(rt, repo, worktree=True)
    assert out["ok"], out
    assert rt.store.get("W1").status == "running"
    ws = rt.store.get("W1")
    merge, note = out["notes"]  # the other notes stay, the new one comes once
    assert "--delete-branch" in merge
    assert note.startswith(f"{NOTE} for W1's folder {ws.worktree} in the profile it opened in (default)")
    assert "not a sign that none exists" in note
    assert fake_gateway.names() == ["create_session", "mutate", "create_session", "submit"]
    [brief] = [kw for name, kw in fake_gateway.calls if name == "submit"]
    assert brief["session_id"] == ws.session_id == "local-fake1"
    assert fake_gateway.projects == {}


def _drop(*path: str):
    def edit(kw: dict, reply: dict) -> dict:
        reply = copy.deepcopy(reply)
        node = reply
        for key in path[:-1]:
            node = node[key]
        node.pop(path[-1])
        return reply
    return edit


def _set_project(value):
    def edit(kw: dict, reply: dict) -> dict:
        return {**reply, "info": {**reply["info"], "project": value}}
    return edit


@pytest.mark.parametrize("edit", [
    _drop("info"),
    _drop("info", "project"),
    _set_project(None),
    _set_project({"slug": "repo", "name": "repo"}),  # no id: nothing it names
    _set_project("repo"),
], ids=["no-info", "no-project-field", "null", "no-id", "not-a-record"])
def test_a_reply_that_names_no_project_record_is_no_confirmation(rt, fake_gateway, repo, edit):
    fake_gateway.projects[str(repo)] = dict(REF)
    fake_gateway.create_reply = edit
    out = _start(rt, repo)
    assert out["ok"], out
    assert len(_project_notes(out)) == 1
    assert fake_gateway.names() == ["create_session", "submit"]


def test_a_project_record_with_more_fields_is_a_confirmation(rt, fake_gateway, repo):
    fake_gateway.projects[str(repo)] = {**REF, "primary_path": str(repo), "icon": "x"}
    (repo / "sub").mkdir()
    out = _start(rt, repo / "sub")  # a folder below the Project's
    assert out["ok"], out
    assert not _project_notes(out)


def test_the_launch_check_reply_is_not_the_opened_session(rt, fake_gateway, repo):
    def check_only(kw: dict, reply: dict) -> dict:
        return {**reply, "info": {**reply["info"], "project": dict(REF) if kw.get("hidden") else None}}

    fake_gateway.create_reply = check_only
    out = _start(rt, repo, worktree=True)
    assert out["ok"], out
    assert len(_project_notes(out)) == 1

    def chat_only(kw: dict, reply: dict) -> dict:
        return {**reply, "info": {**reply["info"], "project": None if kw.get("hidden") else dict(REF)}}

    fake_gateway.create_reply = chat_only
    out = _start(rt, repo, worktree=True, title="Second")
    assert out["ok"], out
    assert not _project_notes(out)


@pytest.mark.parametrize("failing", ["create_session", "submit"])
def test_a_failed_start_keeps_its_error_reply(rt, fake_gateway, repo, failing):
    fake_gateway.fail_on.add(failing)
    out = _start(rt, repo)
    assert not out["ok"] and out["code"] == 4001 and out["ref"] == "W1"
    assert not _project_notes(out)
    assert fake_gateway.names().count("create_session") == 1 and fake_gateway.names().count("submit") <= 1


# -- another profile: the reply of the profile the chat opened in ---------------------------------------------

def test_in_another_profile_only_that_profiles_reply_confirms(world, repo):
    root_gw, worker_gw = world.gateways[_key(world.root)], world.gateways[_key(world.worker)]
    root_gw.projects[str(repo)] = dict(REF)  # the coordinator's profile has one; the chat opens in worker
    out = _start(world.coord, repo, profile="worker")
    assert out["ok"], out
    [note] = _project_notes(out)
    assert f"for W1's folder {repo} in the profile it opened in (worker)" in note
    assert not root_gw.calls
    assert worker_gw.names() == ["create_session", "mutate", "create_session", "mutate", "submit"]

    worker_gw.projects[str(repo)] = dict(REF)
    out = _start(world.coord, repo, profile="worker", title="Second")
    assert out["ok"], out
    assert not _project_notes(out)
    assert root_gw.projects == {str(repo): REF} and worker_gw.projects == {str(repo): REF}


def test_a_rename_note_in_another_profile_stays_next_to_it(world, repo, monkeypatch):
    worker_gw = world.gateways[_key(world.worker)]
    conn_cls = type(worker_gw.connection().__enter__())
    mutate = conn_cls.mutate

    def refuse_rename(self, session_id, operation, snapshot, payload=None, request_id=""):
        if operation == "rename":
            raise GatewayError("session.mutate: storage_unavailable", code=5001)
        return mutate(self, session_id, operation, snapshot, payload, request_id)

    monkeypatch.setattr(conn_cls, "mutate", refuse_rename)
    out = _start(world.coord, repo, profile="worker")
    assert out["ok"], out
    untitled, project = out["notes"]
    assert untitled.startswith("its chat is untitled") and project.startswith(NOTE)
