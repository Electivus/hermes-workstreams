"""work_close keeps everything; work_cleanup removes a closed workstream's own worktree and branch only when
every check passes; work_send recreates a removed worktree. Real git in temp repos, with a bare local
``origin`` (no network); ``gh`` is faked."""

from __future__ import annotations

import json
import shutil
import subprocess
import time
from pathlib import Path

import pytest

from hermes_workstreams import gitops
from hermes_workstreams.tools import Tools


def git(cwd: Path, *args: str) -> str:
    done = subprocess.run(["git", "-C", str(cwd), "-c", "user.email=t@t", "-c", "user.name=t", *args],
                          capture_output=True, text=True, check=True)
    return done.stdout.strip()


@pytest.fixture()
def repo(tmp_path: Path) -> Path:
    origin, repo = tmp_path / "origin.git", tmp_path / "repo"
    git(tmp_path, "init", "-q", "--bare", "-b", "main", str(origin))
    git(tmp_path, "init", "-q", "-b", "main", str(repo))
    (repo / "a.txt").write_text("a\n")
    git(repo, "add", ".")
    git(repo, "commit", "-q", "-m", "init")
    git(repo, "remote", "add", "origin", str(origin))
    git(repo, "push", "-q", "-u", "origin", "main")
    git(repo, "remote", "set-head", "origin", "main")
    return repo


def _tools(rt) -> Tools:
    return Tools(lambda: rt, lambda: "")


def _start(rt, repo: Path) -> tuple[Tools, Path, str]:
    tools = _tools(rt)
    out = json.loads(tools.work_start({"title": "Add X", "instructions": "do it", "cwd": str(repo),
                                       "worktree": True}, session_id="local-coord"))
    assert out["ok"], out
    ws = rt.store.get("W1")
    return tools, Path(ws.worktree), ws.branch


def _commit(worktree: Path, name: str = "x.txt") -> str:
    (worktree / name).write_text("x\n")
    git(worktree, "add", name)
    git(worktree, "commit", "-q", "-m", f"add {name}")
    return git(worktree, "rev-parse", "HEAD")


def _finish(rt, tools: Tools, *, hours_ago: float = 25.0, close: bool = True) -> None:
    """Its turn ended ``hours_ago`` and (optionally) the coordinator closed it."""
    rt.store.note_turn_start("local-fake1", now=time.time() - hours_ago * 3600 - 60)
    rt.store.note_turn_end("W1", now=time.time() - hours_ago * 3600)
    rt.store.update("W1", status="idle", expect_turn=0)
    if close:
        assert json.loads(tools.work_close({"ref": "W1"}, session_id="local-coord"))["ok"]


def _cleanup(tools: Tools, **args) -> dict:
    out = json.loads(tools.work_cleanup(args, session_id="local-coord"))
    assert out["ok"], out
    return out


def _merge_no_ff(repo: Path, branch: str) -> None:
    git(repo, "merge", "-q", "--no-ff", "-m", "merge", branch)
    git(repo, "push", "-q", "origin", "main")


def _squash(repo: Path, branch: str, *, delete_remote: bool) -> None:
    git(repo, "push", "-q", "origin", branch)
    git(repo, "merge", "-q", "--squash", branch)
    git(repo, "commit", "-q", "-m", "squashed")
    git(repo, "push", "-q", "origin", "main")
    if delete_remote:
        git(repo, "push", "-q", "origin", "--delete", branch)


def test_close_deletes_nothing_and_points_to_cleanup(rt, repo):
    tools, wt, branch = _start(rt, repo)
    out = json.loads(tools.work_close({"ref": "W1"}, session_id="local-coord"))
    assert out["ok"] and wt.is_dir() and gitops.branch_tip(str(repo), branch)
    assert any("nothing was deleted" in n and "work_cleanup" in n and "24 h" in n for n in out["notes"])
    assert any(f"its worktree {wt} (branch {branch}) stays" in n for n in out["notes"])
    assert "worktree_note" not in out["closed"]


def test_close_says_when_the_worktree_and_branch_are_already_gone(rt, repo):
    """A PR merged with ``gh pr merge --delete-branch`` took the folder and the local branch before the close:
    the close must not say the worktree stays."""
    tools, wt, branch = _start(rt, repo)
    git(repo, "worktree", "remove", str(wt))
    git(repo, "branch", "-q", "-D", branch)
    out = json.loads(tools.work_close({"ref": "W1"}, session_id="local-coord"))
    [note] = out["notes"]
    assert "stays" not in note and "work_cleanup can remove" not in note
    assert f"its worktree {wt} was already gone, and so was its local branch {branch}" in note
    assert "work_send recreates the worktree" in note
    listed = json.loads(tools.work_list({"include_closed": True}, session_id="local-coord"))["workstreams"][0]
    assert listed["worktree_note"] == out["closed"]["worktree_note"]
    assert "gone" in listed["worktree_note"] and "work_send recreates it" in listed["worktree_note"]
    assert "work_cleanup removed it" not in listed["worktree_note"] and "worktree_removed" not in listed


def test_close_says_when_only_the_folder_is_gone(rt, repo):
    tools, wt, branch = _start(rt, repo)
    shutil.rmtree(wt)  # deleted by hand: git still lists it (prunable) and the branch remains
    [note] = json.loads(tools.work_close({"ref": "W1"}, session_id="local-coord"))["notes"]
    assert f"its worktree {wt} was already gone; its local branch {branch} is still there" in note
    assert "stays" not in note and "work_send recreates the worktree" in note


def test_close_says_when_git_no_longer_lists_the_folder(rt, repo):
    tools, wt, branch = _start(rt, repo)
    shutil.rmtree(wt)
    git(repo, "worktree", "prune")
    wt.mkdir()  # a plain folder now: work_send would not recreate it and work_cleanup would keep it
    out = json.loads(tools.work_close({"ref": "W1"}, session_id="local-coord"))
    [note] = out["notes"]
    assert f"the folder {wt} is still on disk, but git no longer lists it as a worktree" in note
    assert "work_cleanup will leave it alone" in note and "recreates" not in note
    assert "no longer lists" in out["closed"]["worktree_note"]


def test_close_trusts_the_folder_when_git_cannot_be_asked(rt, repo, monkeypatch):
    tools, wt, branch = _start(rt, repo)
    monkeypatch.setattr(gitops, "listed_worktrees", lambda root: None)
    out = json.loads(tools.work_close({"ref": "W1"}, session_id="local-coord"))
    assert any(f"its worktree {wt} (branch {branch}) stays" in n for n in out["notes"])
    assert "worktree_note" not in out["closed"]


def test_close_that_archived_the_chat_says_so_when_the_wait_for_its_note_cannot_be_read(rt, repo, fake_gateway):
    """``cleanup_after_hours`` only words the close's note. A read that failed after the archive answered
    "nothing was done, try again" while the chat was archived and the workstream stayed open."""
    from hermes_workstreams.runtime import Runtime

    _start(rt, repo)
    rt.store.update("W1", status="idle", expect_turn=0)

    def settings(key, default):
        if key == "cleanup_after_hours":
            raise OSError("config.yaml can't be read")
        return default

    broken = Runtime(rt.home, settings=settings, gateway=fake_gateway, start_thread=False)
    out = json.loads(_tools(broken).work_close({"ref": "W1", "archive": True}, session_id="local-coord"))
    assert out["ok"], out
    assert "chat archived" in out["notes"]
    assert any("it waits cleanup_after_hours after the last turn" in n for n in out["notes"]), out["notes"]
    assert rt.store.get("W1").closed_at is not None


def test_list_asks_git_once_per_repository(rt, repo, monkeypatch):
    tools, wt, branch = _start(rt, repo)
    for title in ("Add Y", "Add Z"):
        assert json.loads(tools.work_start({"title": title, "instructions": "do it", "cwd": str(repo),
                                            "worktree": True}, session_id="local-coord"))["ok"]
    asked: list = []
    real = gitops.listed_worktrees
    monkeypatch.setattr(gitops, "listed_worktrees", lambda root: asked.append(root) or real(root))
    rows = json.loads(tools.work_list({}, session_id="local-coord"))["workstreams"]
    assert len(rows) == 3 and not any("worktree_note" in r for r in rows) and len(asked) == 1


def test_dry_run_then_confirm_removes_a_merged_worktree(rt, repo):
    tools, wt, branch = _start(rt, repo)
    _commit(wt)
    _merge_no_ff(repo, branch)
    _finish(rt, tools)
    out = _cleanup(tools)
    assert out["dry_run"] and out["cleanup_after_hours"] == 24
    [item] = out["workstreams"]
    assert item["action"] == "would remove" and "in origin/main" in item["merged"]
    assert wt.is_dir() and gitops.branch_tip(str(repo), branch)  # a dry run touches nothing
    [item] = _cleanup(tools, confirm=True)["workstreams"]
    assert item["action"] == "removed"
    assert not wt.exists() and not gitops.branch_tip(str(repo), branch)
    assert str(wt.resolve()) not in gitops.worktrees(str(repo))
    ws = rt.store.get("W1")
    assert ws.cleaned_at and ws.worktree == str(wt)  # kept, so work_send can bring it back
    listed = json.loads(tools.work_list({"include_closed": True}, session_id="local-coord"))["workstreams"][0]
    assert listed["worktree_removed"] and "work_cleanup removed it" in listed["worktree_note"]
    [note] = json.loads(tools.work_close({"ref": "W1"}, session_id="local-coord"))["notes"]  # closed once more
    assert f"its worktree {wt} was already gone (work_cleanup removed it), and so was its local branch" in note
    again = _cleanup(tools, confirm=True)["workstreams"][0]
    assert again["action"] == "none" and "removed it" in again["reasons"][0]


def test_squash_merge_counts_once_the_remote_branch_is_gone(rt, repo):
    tools, wt, branch = _start(rt, repo)
    _commit(wt)
    _squash(repo, branch, delete_remote=False)
    _finish(rt, tools)
    [item] = _cleanup(tools)["workstreams"]
    assert item["action"] == "keep" and "not merged" in item["reasons"][0]  # remote branch still there
    git(repo, "push", "-q", "origin", "--delete", branch)
    [item] = _cleanup(tools, confirm=True)["workstreams"]
    assert item["action"] == "removed" and "remote branch is gone" in item["merged"]


def test_merged_pull_request_from_gh(rt, repo, monkeypatch):
    tools, wt, branch = _start(rt, repo)
    tip = _commit(wt)
    _squash(repo, branch, delete_remote=False)
    _finish(rt, tools)
    asked: list = []

    def gh(root, *args, **kw):
        asked.append(args)
        rows = [{"number": 7, "url": "https://example.invalid/pull/7", "headRefOid": tip, "baseRefName": "main"}]
        return subprocess.CompletedProcess(args, 0, json.dumps(rows), "")

    monkeypatch.setattr(gitops, "_gh", gh)
    [item] = _cleanup(tools, confirm=True)["workstreams"]
    assert item["action"] == "removed" and item["merged"] == "pull request #7 merged into main"
    assert asked and asked[0][:8] == ("pr", "list", "--head", branch, "--base", "main", "--state", "merged")


def test_gh_pr_merged_into_another_branch_does_not_count(rt, repo, monkeypatch):
    tools, wt, branch = _start(rt, repo)
    tip = _commit(wt)
    git(repo, "push", "-q", "origin", branch)
    _finish(rt, tools)
    rows = [{"number": 8, "headRefOid": tip, "baseRefName": "staging"}]  # gh ignoring --base, say
    monkeypatch.setattr(gitops, "_gh", lambda root, *a, **k: subprocess.CompletedProcess(a, 0, json.dumps(rows), ""))
    [item] = _cleanup(tools, confirm=True)["workstreams"]
    assert item["action"] == "keep" and "not merged into origin/main" in item["reasons"][0] and wt.is_dir()


def test_gh_pr_with_an_older_head_does_not_cover_newer_commits(rt, repo, monkeypatch):
    tools, wt, branch = _start(rt, repo)
    first = _commit(wt, "x.txt")
    _squash(repo, branch, delete_remote=True)
    _commit(wt, "y.txt")  # work after the PR merged, never pushed
    _finish(rt, tools)
    rows = [{"number": 7, "headRefOid": first, "baseRefName": "main"}]
    monkeypatch.setattr(gitops, "_gh", lambda root, *a, **k: subprocess.CompletedProcess(a, 0, json.dumps(rows), ""))
    [item] = _cleanup(tools, confirm=True)["workstreams"]
    assert item["action"] == "keep" and "not merged" in item["reasons"][0] and wt.is_dir()


def test_unmerged_unpushed_work_stays(rt, repo):
    tools, wt, branch = _start(rt, repo)
    _commit(wt)
    _finish(rt, tools)
    [item] = _cleanup(tools, confirm=True)["workstreams"]
    assert item["action"] == "keep" and "not merged" in item["reasons"][0]
    assert wt.is_dir() and gitops.branch_tip(str(repo), branch)


def test_dirty_worktree_is_never_removed(rt, repo):
    tools, wt, branch = _start(rt, repo)
    _merge_no_ff(repo, branch)
    _finish(rt, tools)
    (wt / "notes.txt").write_text("untracked\n")
    [item] = _cleanup(tools, confirm=True)["workstreams"]
    assert item["action"] == "keep" and "uncommitted or untracked" in item["reasons"][0]
    assert (wt / "notes.txt").exists()


def test_open_recent_and_running_workstreams_stay(rt, repo, fake_gateway):
    tools, wt, branch = _start(rt, repo)
    _merge_no_ff(repo, branch)
    _finish(rt, tools, hours_ago=1, close=False)
    [item] = _cleanup(tools, ref="W1", confirm=True)["workstreams"]
    reasons = " | ".join(item["reasons"])
    assert item["action"] == "keep" and "still open" in reasons and "ended 1 h ago" in reasons
    assert "cleanup_after_hours" in reasons
    assert json.loads(tools.work_close({"ref": "W1"}, session_id="local-coord"))["ok"]
    rt.test_settings["cleanup_after_hours"] = 0.5
    rt.store.note_turn_start("local-fake1")  # the user talks to it in its own chat
    fake_gateway.sessions["local-fake1"]["running"] = True
    [item] = _cleanup(tools, confirm=True)["workstreams"]
    assert item["action"] == "keep" and item["reasons"] == ["its chat is running a turn"]
    rt.store.note_turn_start("local-fake1", now=time.time() - 7200)
    rt.store.note_turn_end("W1", now=time.time() - 3600)  # the hooks missed the newer turn; the gateway knows
    [item] = _cleanup(tools, confirm=True)["workstreams"]
    assert item["action"] == "keep" and item["reasons"] == ["its chat is running a turn"]
    fake_gateway.sessions["local-fake1"]["running"] = False
    fake_gateway.sessions["local-fake1"]["prompts"] = [{"kind": "approval", "prompt_id": "p1"}]
    [item] = _cleanup(tools, confirm=True)["workstreams"]
    assert item["action"] == "keep" and item["reasons"] == ["its chat is waiting for an answer"]
    fake_gateway.sessions["local-fake1"]["prompts"] = []
    assert _cleanup(tools, confirm=True)["workstreams"][0]["action"] == "removed"


def test_a_turn_end_no_hook_saw_is_settled_and_the_wait_starts_then(rt, repo, fake_gateway):
    tools, wt, branch = _start(rt, repo)
    _merge_no_ff(repo, branch)
    rt.store.note_turn_start("local-fake1", now=time.time() - 30 * 3600)  # its end never reached a hook
    assert json.loads(tools.work_close({"ref": "W1"}, session_id="local-coord"))["ok"]
    assert rt.store.get("W1").in_turn and rt.store.get("W1").status == "running"
    [item] = _cleanup(tools, confirm=True)["workstreams"]  # the gateway says idle
    assert item["action"] == "keep" and "ended 0 s ago" in item["reasons"][0] and wt.is_dir()
    ws = rt.store.get("W1")
    assert not ws.in_turn and ws.status == "idle"
    rt.store.note_turn_end("W1", now=time.time() - 25 * 3600)  # a day later
    assert _cleanup(tools, confirm=True)["workstreams"][0]["action"] == "removed"


def test_settled_turn_with_no_wait_is_removed_at_once(rt, repo):
    tools, wt, branch = _start(rt, repo)
    _merge_no_ff(repo, branch)
    rt.store.note_turn_start("local-fake1", now=time.time() - 30 * 3600)
    assert json.loads(tools.work_close({"ref": "W1"}, session_id="local-coord"))["ok"]
    rt.test_settings["cleanup_after_hours"] = 0
    assert _cleanup(tools, confirm=True)["workstreams"][0]["action"] == "removed"


def test_a_turn_that_starts_during_the_merge_checks_stops_the_removal(rt, repo, fake_gateway, monkeypatch):
    tools, wt, branch = _start(rt, repo)
    _merge_no_ff(repo, branch)
    _finish(rt, tools)
    real = gitops.refresh_default

    def busy_meanwhile(root):
        rt.store.note_turn_start("local-fake1")  # the user writes in its chat while git fetches
        fake_gateway.sessions["local-fake1"]["running"] = True
        return real(root)

    monkeypatch.setattr(gitops, "refresh_default", busy_meanwhile)
    [item] = _cleanup(tools, confirm=True)["workstreams"]
    assert item["action"] == "keep" and "active during the checks" in item["reasons"][0] and wt.is_dir()


def test_a_turn_only_the_gateway_saw_during_the_checks_stops_the_removal(rt, repo, fake_gateway, monkeypatch):
    tools, wt, branch = _start(rt, repo)
    _merge_no_ff(repo, branch)
    _finish(rt, tools)
    real = gitops.merged

    def busy_meanwhile(*args):
        fake_gateway.sessions["local-fake1"]["running"] = True  # no hook fired (yet)
        return real(*args)

    monkeypatch.setattr(gitops, "merged", busy_meanwhile)
    [item] = _cleanup(tools, confirm=True)["workstreams"]
    assert item["action"] == "keep" and item["reasons"] == ["its chat is running a turn"] and wt.is_dir()


def test_a_branch_switch_during_the_checks_stops_the_removal(rt, repo, monkeypatch):
    tools, wt, branch = _start(rt, repo)
    _merge_no_ff(repo, branch)
    _finish(rt, tools)
    real = gitops.refresh_default

    def switch_meanwhile(root):  # a new branch with an unmerged commit, checked out there
        git(wt, "switch", "-q", "-c", "feature/late")
        _commit(wt, "late.txt")
        return real(root)

    monkeypatch.setattr(gitops, "refresh_default", switch_meanwhile)
    [item] = _cleanup(tools, confirm=True)["workstreams"]
    assert item["action"] == "keep" and "refs/heads/feature/late checked out" in " ".join(item["reasons"])
    assert (wt / "late.txt").exists() and gitops.branch_tip(str(repo), branch)


def test_a_turn_that_came_and_went_during_the_checks_stops_the_removal(rt, repo, monkeypatch):
    tools, wt, branch = _start(rt, repo)
    _merge_no_ff(repo, branch)
    _finish(rt, tools)
    real = gitops.merged

    def quick_turn(*args):
        rt.store.note_turn_start("local-fake1")
        rt.store.note_tool("local-fake1", "read_file")
        rt.store.note_turn_end("W1")
        return real(*args)

    monkeypatch.setattr(gitops, "merged", quick_turn)
    [item] = _cleanup(tools, confirm=True)["workstreams"]
    assert item["action"] == "keep" and "active during the checks" in item["reasons"][0] and wt.is_dir()


def test_the_wait_counts_from_activity_seen_after_the_turn_ended(rt, repo):
    tools, wt, branch = _start(rt, repo)
    _merge_no_ff(repo, branch)
    _finish(rt, tools)  # its turn ended 25 h ago ...
    rt.store.note_tool("local-fake1", "skill_manage", now=time.time() - 3600)  # ... the review wrote 1 h ago
    [item] = _cleanup(tools, confirm=True)["workstreams"]
    assert item["action"] == "keep" and wt.is_dir()
    assert "ended 25 h ago and it was last active 1 h ago" in item["reasons"][0]
    assert "cleanup waits 24 h (cleanup_after_hours)" in item["reasons"][0]
    rt.store.note_tool("local-fake1", "skill_manage", now=time.time() - 24.5 * 3600)  # a day later
    assert _cleanup(tools, confirm=True)["workstreams"][0]["action"] == "removed"


def test_review_activity_during_the_checks_stops_the_removal(rt, repo, monkeypatch):
    tools, wt, branch = _start(rt, repo)
    _merge_no_ff(repo, branch)
    _finish(rt, tools)
    rt.test_settings["cleanup_after_hours"] = 0
    real = gitops.merged

    def review_meanwhile(*args):
        rt.store.note_tool("local-fake1", "skill_view")  # after the turn: not counted, still activity
        return real(*args)

    monkeypatch.setattr(gitops, "merged", review_meanwhile)
    [item] = _cleanup(tools, confirm=True)["workstreams"]
    assert item["action"] == "keep" and item["reasons"] == ["it was active during the checks; try again later"]
    assert wt.is_dir() and rt.store.get("W1").tool_calls == 0


def test_a_commit_during_the_checks_stops_the_removal(rt, repo, monkeypatch):
    tools, wt, branch = _start(rt, repo)
    _merge_no_ff(repo, branch)
    _finish(rt, tools)
    real = gitops.refresh_default

    def commit_meanwhile(root):
        _commit(wt, "late.txt")
        return real(root)

    monkeypatch.setattr(gitops, "refresh_default", commit_meanwhile)
    [item] = _cleanup(tools, confirm=True)["workstreams"]
    assert item["action"] == "keep" and "moved during the checks" in item["reasons"][0]
    assert (wt / "late.txt").exists()


def test_paths_the_plugin_did_not_create_are_left_alone(rt, repo, tmp_path):
    tools, wt, branch = _start(rt, repo)
    _merge_no_ff(repo, branch)
    _finish(rt, tools)
    elsewhere = tmp_path / "elsewhere"
    git(repo, "worktree", "add", "-q", "-b", "ws/other", str(elsewhere))
    rt.store.update("W1", worktree=str(elsewhere), branch="ws/other")
    [item] = _cleanup(tools, confirm=True)["workstreams"]
    assert item["action"] == "keep" and "isn't one the plugin created" in item["reasons"][0]
    assert elsewhere.is_dir()


def test_branch_switched_inside_the_worktree_stays(rt, repo):
    tools, wt, branch = _start(rt, repo)
    _merge_no_ff(repo, branch)
    git(wt, "switch", "-q", "-c", "feature/elsewhere")
    _finish(rt, tools)
    [item] = _cleanup(tools, confirm=True)["workstreams"]
    assert item["action"] == "keep" and "refs/heads/feature/elsewhere checked out" in item["reasons"][0]


def test_remove_keeps_a_branch_that_moved(repo, tmp_path):
    wt = repo / ".worktrees" / "w9-x"
    git(repo, "worktree", "add", "-q", "-b", "ws/w9-x", str(wt))
    checked = git(repo, "rev-parse", "ws/w9-x")
    moved = _commit(wt)  # the branch moved after the checks looked at it
    result = gitops.remove(str(repo), str(wt), "ws/w9-x", checked)
    assert result.removed_worktree and not result.removed_branch
    assert gitops.branch_tip(str(repo), "ws/w9-x") == moved


@pytest.mark.parametrize("tip", ["", "0" * 40, "HEAD", "main"])
def test_remove_needs_a_real_commit_to_check_against(repo, tip):
    wt = repo / ".worktrees" / "w9-x"
    git(repo, "worktree", "add", "-q", "-b", "ws/w9-x", str(wt))
    result = gitops.remove(str(repo), str(wt), "ws/w9-x", tip)
    assert not result.removed_worktree and not result.removed_branch and wt.is_dir()


def test_fresh_branch_skips_names_taken_locally_or_on_origin(repo):
    git(repo, "branch", "ws/w1-x-r2")
    git(repo, "branch", "ws/w1-x-r3")
    git(repo, "push", "-q", "origin", "ws/w1-x-r3")
    git(repo, "branch", "-q", "-D", "ws/w1-x-r3")
    git(repo, "update-ref", "-d", "refs/remotes/origin/ws/w1-x-r3")  # on origin, unknown here
    assert gitops.fresh_branch(str(repo), "ws/w1-x") == "ws/w1-x-r4"
    assert gitops.fresh_branch(str(repo), "ws/w1-x-r2") == "ws/w1-x-r4"


def test_a_workstream_cannot_clean_up(rt, repo):
    tools, wt, branch = _start(rt, repo)
    out = json.loads(tools.work_cleanup({"confirm": True}, session_id="local-fake1"))
    assert not out["ok"] and "can't clean up" in out["error"]


def test_send_recreates_a_removed_worktree_on_a_fresh_branch(rt, repo, fake_gateway):
    tools, wt, branch = _start(rt, repo)
    _commit(wt)
    _merge_no_ff(repo, branch)
    _finish(rt, tools)
    assert _cleanup(tools, confirm=True)["workstreams"][0]["action"] == "removed"
    _commit(repo, "later.txt")  # main moves on after the cleanup
    git(repo, "push", "-q", "origin", "main")
    git(repo, "reset", "-q", "--hard", "HEAD~1")  # the local main is behind; origin/main is not
    out = json.loads(tools.work_send({"ref": "W1", "text": "one more thing"}, session_id="local-coord"))
    assert out["ok"] and out["outcome"] == "started"
    new = f"{branch}-r2"
    assert out["worktree_recreated"] == {"path": str(wt), "branch": new, "from": "origin/main",
                                         "previous_branch": branch}
    assert any("recreated" in n for n in out["notes"])
    assert wt.is_dir() and git(wt, "branch", "--show-current") == new
    assert git(wt, "rev-parse", "HEAD") == git(repo, "rev-parse", "origin/main")
    assert (wt / "later.txt").exists()  # fetched: the up-to-date default branch
    text = [kw for name, kw in fake_gateway.calls if name == "submit"][-1]["text"]
    assert text.startswith("[from the coordinator chat]\n(The workstreams plugin recreated your worktree")
    assert "was merged and removed by work_cleanup" in text and text.endswith("one more thing")
    ws = rt.store.get("W1")
    assert ws.branch == new and ws.cleaned_at is None and ws.closed_at is None


def test_send_recreates_a_worktree_deleted_by_hand(rt, repo):
    tools, wt, branch = _start(rt, repo)
    _finish(rt, tools)
    shutil.rmtree(wt)  # git still lists it (prunable) and the old branch remains
    out = json.loads(tools.work_send({"ref": "W1", "text": "go on"}, session_id="local-coord"))
    assert out["ok"] and out["worktree_recreated"]["branch"] == f"{branch}-r2"
    assert wt.is_dir() and gitops.branch_tip(str(repo), branch)  # the old branch is untouched


def test_the_recreation_notice_survives_a_failed_delivery(rt, repo, fake_gateway):
    from hermes_workstreams.gateway_client import GatewayError

    tools, wt, branch = _start(rt, repo)
    _finish(rt, tools)
    shutil.rmtree(wt)
    fake_gateway.errors["resume"] = GatewayError("session.resume: storage_unavailable", code=4001)
    out = json.loads(tools.work_send({"ref": "W1", "text": "first"}, session_id="local-coord"))
    assert not out["ok"] and out["worktree_recreated"]["branch"] == f"{branch}-r2" and wt.is_dir()
    del fake_gateway.errors["resume"]
    out = json.loads(tools.work_send({"ref": "W1", "text": "continue"}, session_id="local-coord"))
    assert out["ok"] and out["worktree_recreated"]["branch"] == f"{branch}-r2"
    assert any("still has to hear" in n for n in out["notes"])
    text = [kw for name, kw in fake_gateway.calls if name == "submit"][-1]["text"]
    assert "recreated your worktree" in text and text.endswith("continue")
    out = json.loads(tools.work_send({"ref": "W1", "text": "and more"}, session_id="local-coord"))
    assert "worktree_recreated" not in out
    assert [kw for name, kw in fake_gateway.calls if name == "submit"][-1]["text"] == \
        "[from the coordinator chat]\nand more"


def test_send_reports_when_the_worktree_cannot_come_back(rt, repo, fake_gateway):
    tools, wt, branch = _start(rt, repo)
    _finish(rt, tools)
    shutil.rmtree(wt)
    rt.store.update("W1", worktree=str(wt))
    shutil.rmtree(repo)
    before = fake_gateway.names().count("submit")
    out = json.loads(tools.work_send({"ref": "W1", "text": "go on"}, session_id="local-coord"))
    assert not out["ok"] and "couldn't be recreated" in out["error"]
    assert fake_gateway.names().count("submit") == before
