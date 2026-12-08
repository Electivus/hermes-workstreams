"""A workstream's worktree is in ``skills.trusted_project_dirs`` exactly while it exists and its main checkout
is listed. Real git in temp repos with a bare local ``origin``."""

from __future__ import annotations

import contextvars
import json
import shutil
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

from hermes_workstreams.tools import Tools

COORD = "local-coord"


def git(cwd: Path, *args: str) -> str:
    done = subprocess.run(["git", "-C", str(cwd), "-c", "user.email=t@t", "-c", "user.name=t", *args],
                          capture_output=True, text=True, check=True)
    return done.stdout.strip()


@pytest.fixture()
def repo(tmp_path: Path) -> Path:
    origin, repo = tmp_path / "origin.git", tmp_path / "repo"
    git(tmp_path, "init", "-q", "--bare", "-b", "main", str(origin))
    git(tmp_path, "init", "-q", "-b", "main", str(repo))
    skill = repo / ".agents" / "skills" / "verify-thing" / "SKILL.md"
    skill.parent.mkdir(parents=True)
    skill.write_text("---\nname: verify-thing\ndescription: Use to verify the thing.\n---\n\nRun it.\n")
    git(repo, "add", ".")
    git(repo, "commit", "-q", "-m", "init")
    git(repo, "remote", "add", "origin", str(origin))
    git(repo, "push", "-q", "-u", "origin", "main")
    git(repo, "remote", "set-head", "origin", "main")
    return repo.resolve()


def _tools(rt) -> Tools:
    return Tools(lambda: rt, lambda: "")


def _start(tools: Tools, repo: Path, title: str = "Add X", **extra) -> dict:
    return json.loads(tools.work_start({"title": title, "instructions": "do it", "cwd": str(repo),
                                        "worktree": True, **extra}, session_id=COORD))


def _trust(cfg, *entries: object) -> None:
    cfg.raw = {"model": {"default": "m"}, "skills": {"trusted_project_dirs": [str(e) for e in entries]}}


def _merged_and_closed(rt, tools: Tools, repo: Path, ref: str = "W1") -> None:
    ws = rt.store.get(ref)
    (Path(ws.worktree) / "x.txt").write_text("x\n")
    git(Path(ws.worktree), "add", "x.txt")
    git(Path(ws.worktree), "commit", "-q", "-m", "add x")
    git(repo, "merge", "-q", "--no-ff", "-m", "merge", ws.branch)
    git(repo, "push", "-q", "origin", "main")
    _closed(rt, tools, ref)


def _closed(rt, tools: Tools, ref: str = "W1") -> None:
    rt.store.note_turn_start(rt.store.get(ref).session_id, now=time.time() - 25 * 3600 - 60)
    rt.store.note_turn_end(ref, now=time.time() - 25 * 3600)
    rt.store.update(ref, status="idle", expect_turn=0)
    assert json.loads(tools.work_close({"ref": ref}, session_id=COORD))["ok"]


def _cleanup(tools: Tools, **args) -> dict:
    out = json.loads(tools.work_cleanup(args, session_id=COORD))
    assert out["ok"], out
    return out


# -- work_start --------------------------------------------------------------------------------------------

def test_a_worktree_of_a_trusted_checkout_is_trusted_before_its_session_is_created(rt, fake_gateway,
                                                                                   hermes_config, repo):
    _trust(hermes_config, repo)
    hermes_config.log = fake_gateway.calls
    out = _start(_tools(rt), repo)
    assert out["ok"], out
    wt = rt.store.get("W1").worktree
    assert hermes_config.trusted() == [str(repo), _own(wt)]
    assert hermes_config.raw["model"] == {"default": "m"}
    names = fake_gateway.names()
    chat = next(i for i, (name, kw) in enumerate(fake_gateway.calls) if name == "create_session"
                and not kw.get("hidden"))
    assert names.index("save_config") < chat
    assert any(f"{wt} is in skills.trusted_project_dirs, as {repo} is" in n and "work_cleanup" in n
               for n in out["notes"])


def test_a_worktree_of_an_untrusted_checkout_is_not_trusted(rt, fake_gateway, hermes_config, repo):
    _trust(hermes_config, repo.parent / "elsewhere")
    hermes_config.log = fake_gateway.calls
    out = _start(_tools(rt), repo)
    assert out["ok"], out
    assert hermes_config.trusted() == [str(repo.parent / "elsewhere")]
    assert "save_config" not in fake_gateway.names()
    assert any(f"{repo} is not in skills.trusted_project_dirs" in n and f"hermes skills trust {repo}" in n
               for n in out["notes"])


def test_an_entry_is_read_the_way_hermes_reads_it(rt, hermes_config, repo, monkeypatch):
    monkeypatch.setenv("WS_TRUST_PARENT", str(repo.parent))
    _trust(hermes_config, "${WS_TRUST_PARENT}/repo/")
    assert _start(_tools(rt), repo)["ok"]
    assert hermes_config.trusted() == ["${WS_TRUST_PARENT}/repo/", _own(rt.store.get("W1").worktree)]


def test_a_start_without_a_worktree_trusts_nothing(rt, fake_gateway, hermes_config, repo):
    _trust(hermes_config, repo)
    hermes_config.log = fake_gateway.calls
    out = _start(_tools(rt), repo, worktree=False)
    assert out["ok"] and hermes_config.trusted() == [str(repo)] and "save_config" not in fake_gateway.names()


def test_two_starts_at_once_both_trust_their_worktrees(rt, hermes_config, repo):
    _trust(hermes_config, repo)
    hermes_config.slow_read_s = 0.3  # without the lock, both starts read the list before either writes it
    tools, results = _tools(rt), {}
    threads = [threading.Thread(target=lambda t=t: results.setdefault(t, _start(tools, repo, t)))
               for t in ("First", "Second")]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert all(r["ok"] for r in results.values()), results
    assert sorted(hermes_config.trusted()) == sorted([str(repo), _own(rt.store.get("W1").worktree),
                                                      _own(rt.store.get("W2").worktree)])


def test_a_trust_write_that_does_not_land_is_said_and_the_start_goes_on(rt, hermes_config, repo):
    _trust(hermes_config, repo)
    hermes_config.managed = True
    out = _start(_tools(rt), repo)
    assert out["ok"] and rt.store.get("W1").status == "running"
    assert hermes_config.trusted() == [str(repo)]
    assert any("couldn't add" in n and "skills.trusted_project_dirs" in n for n in out["notes"])


def test_without_hermes_config_the_start_goes_on(rt, repo, monkeypatch):
    monkeypatch.setitem(sys.modules, "hermes_cli.config", None)
    out = _start(_tools(rt), repo)
    assert out["ok"] and any("skills.trusted_project_dirs" in n for n in out["notes"])


# -- work_cleanup and work_send ----------------------------------------------------------------------------

def test_cleanup_takes_the_trust_off_with_the_worktree(rt, hermes_config, repo):
    _trust(hermes_config, repo)
    tools = _tools(rt)
    assert _start(tools, repo)["ok"]
    wt = rt.store.get("W1").worktree
    _merged_and_closed(rt, tools, repo)
    dry = _cleanup(tools)
    [item] = dry["workstreams"]
    assert item["action"] == "would remove" and item["trust"] == "would untrust"
    assert hermes_config.trusted() == [str(repo), _own(wt)]
    [item] = _cleanup(tools, confirm=True)["workstreams"]
    assert item["action"] == "removed" and item["trust"] == "untrusted"
    assert hermes_config.trusted() == [str(repo)] and not Path(wt).exists()


def test_cleanup_untrusts_a_worktree_removed_by_hand(rt, hermes_config, repo):
    _trust(hermes_config, repo)
    tools = _tools(rt)
    assert _start(tools, repo)["ok"]
    wt = rt.store.get("W1").worktree
    _closed(rt, tools)
    shutil.rmtree(wt)
    dry = _cleanup(tools)
    [item] = dry["workstreams"]
    assert item["action"] == "none" and item["trust"] == "would untrust" and "confirm=true" in dry["next"]
    assert hermes_config.trusted() == [str(repo), _own(wt)]
    [item] = _cleanup(tools, confirm=True)["workstreams"]
    assert item["action"] == "none" and item["trust"] == "untrusted"
    assert hermes_config.trusted() == [str(repo)]
    [item] = _cleanup(tools, confirm=True)["workstreams"]
    assert "trust" not in item


def test_a_kept_worktree_keeps_its_trust(rt, hermes_config, repo):
    _trust(hermes_config, repo)
    tools = _tools(rt)
    assert _start(tools, repo)["ok"]
    wt = Path(rt.store.get("W1").worktree)
    (wt / "y.txt").write_text("y\n")
    git(wt, "add", "y.txt")
    git(wt, "commit", "-q", "-m", "add y")
    _closed(rt, tools)
    [item] = _cleanup(tools, confirm=True)["workstreams"]
    assert item["action"] == "keep" and "trust" not in item
    assert hermes_config.trusted() == [str(repo), _own(str(wt))]


def test_send_trusts_a_recreated_worktree_again(rt, hermes_config, repo):
    _trust(hermes_config, repo)
    tools = _tools(rt)
    assert _start(tools, repo)["ok"]
    wt = rt.store.get("W1").worktree
    _merged_and_closed(rt, tools, repo)
    assert _cleanup(tools, confirm=True)["workstreams"][0]["trust"] == "untrusted"
    out = json.loads(tools.work_send({"ref": "W1", "text": "one more thing"}, session_id=COORD))
    assert out["ok"] and out["worktree_recreated"]["path"] == wt
    assert hermes_config.trusted() == [str(repo), _own(wt)]
    assert any(f"{wt} is in skills.trusted_project_dirs" in n for n in out["notes"])


# -- a held lock, symlinks, a start from a worktree, and what cleanup leaves --------------------------------

def test_a_held_trust_lock_delays_a_start_only_briefly(rt, hermes_config, repo, monkeypatch):
    import fcntl

    from hermes_workstreams import trust

    monkeypatch.setattr(trust, "TIMEOUT_S", 0.3, raising=False)
    _trust(hermes_config, repo)
    lock = rt.home / "plugin-data" / "workstreams" / "trust.lock"
    lock.parent.mkdir(parents=True, exist_ok=True)
    holder = open(lock, "a")  # another writer that never lets go
    fcntl.flock(holder, fcntl.LOCK_EX)
    result: dict = {}
    thread = threading.Thread(target=lambda: result.update(_start(_tools(rt), repo)))
    try:
        thread.start()
        thread.join(5)
        assert not thread.is_alive(), "work_start waited on the trust lock with no limit"
    finally:
        holder.close()
        thread.join(10)
    assert result["ok"] and hermes_config.trusted() == [str(repo)]
    assert any("couldn't add" in n and "trust lock" in n for n in result["notes"])


def test_cleanup_removes_only_the_entry_it_added_even_through_a_symlink(rt, hermes_config, repo, tmp_path):
    _trust(hermes_config, repo)
    tools = _tools(rt)
    assert _start(tools, repo)["ok"]
    wt = rt.store.get("W1").worktree
    git(repo, "worktree", "remove", wt)
    _closed(rt, tools)
    unrelated = tmp_path / "user-trusted-offline"
    hermes_config.raw["skills"]["trusted_project_dirs"] = [str(repo), _own(wt), str(unrelated)]
    Path(wt).symlink_to(unrelated, target_is_directory=True)  # dangling: the old path now names the user's folder
    [item] = _cleanup(tools, ref="W1", confirm=True)["workstreams"]
    assert item["trust"] == "untrusted"
    assert hermes_config.trusted() == [str(repo), str(unrelated)]


def test_cleanup_leaves_the_trust_of_an_open_workstream(rt, hermes_config, repo):
    _trust(hermes_config, repo)
    tools = _tools(rt)
    assert _start(tools, repo)["ok"]
    wt = rt.store.get("W1").worktree
    shutil.rmtree(wt)
    [item] = _cleanup(tools, ref="W1", confirm=True)["workstreams"]
    assert "trust" not in item and any("still open" in r for r in item["reasons"])
    assert hermes_config.trusted() == [str(repo), _own(wt)]


def test_cleanup_leaves_an_entry_the_user_added_for_a_worktree_it_never_trusted(rt, hermes_config, repo):
    tools = _tools(rt)
    assert _start(tools, repo)["ok"]  # the checkout isn't trusted, so the plugin trusts nothing
    wt = rt.store.get("W1").worktree
    _trust(hermes_config, wt)  # the user trusts the worktree by hand
    _closed(rt, tools)
    shutil.rmtree(wt)
    [item] = _cleanup(tools, ref="W1", confirm=True)["workstreams"]
    assert "trust" not in item and hermes_config.trusted() == [wt]


def test_a_start_from_inside_a_worktree_asks_the_main_checkout(rt, hermes_config, repo):
    _trust(hermes_config, repo)
    tools = _tools(rt)
    assert _start(tools, repo)["ok"]
    wt1 = rt.store.get("W1").worktree
    _trust(hermes_config, wt1)  # the user revoked the main checkout; W1's own entry stays
    out = _start(tools, Path(wt1), "Nested")
    assert out["ok"] and hermes_config.trusted() == [wt1]


def test_a_symlinked_worktrees_folder_is_not_trusted(rt, hermes_config, repo, tmp_path):
    _trust(hermes_config, repo)
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    (repo / ".worktrees").symlink_to(elsewhere, target_is_directory=True)
    out = _start(_tools(rt), repo)
    assert out["ok"] and hermes_config.trusted() == [str(repo)]
    assert any("outside" in n and "isn't trusted" in n for n in out["notes"])


def test_a_symlink_at_the_worktree_path_is_not_trusted(rt, hermes_config, repo, tmp_path):
    _trust(hermes_config, repo)
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    (repo / ".worktrees").mkdir()
    (repo / ".worktrees" / "w1-add-x").symlink_to(elsewhere, target_is_directory=True)
    out = _start(_tools(rt), repo)
    assert out["ok"] and hermes_config.trusted() == [str(repo)]


def test_a_start_refused_after_the_trust_write_takes_the_trust_off(rt, fake_gateway, hermes_config, repo):
    _trust(hermes_config, repo)
    fake_gateway.fail_on.add("submit")
    out = _start(_tools(rt), repo)
    assert not out["ok"] and Path(rt.store.get("W1").worktree).is_dir()
    assert hermes_config.trusted() == [str(repo)]
    assert any("taken off skills.trusted_project_dirs" in n for n in out["notes"])


def test_the_other_entries_stay_as_written(rt, hermes_config, repo):
    others = [str(repo), None, 123, "  /somewhere/else  "]
    hermes_config.raw = {"skills": {"trusted_project_dirs": list(others)}}
    tools = _tools(rt)
    assert _start(tools, repo)["ok"]
    wt = rt.store.get("W1").worktree
    assert hermes_config.trusted() == [*others, _own(wt)]
    _closed(rt, tools)
    shutil.rmtree(wt)
    assert _cleanup(tools, ref="W1", confirm=True)["workstreams"][0]["trust"] == "untrusted"
    assert hermes_config.trusted() == others


def test_cleanup_takes_off_its_exact_string_not_a_padded_copy(rt, hermes_config, repo):
    _trust(hermes_config, repo)
    tools = _tools(rt)
    assert _start(tools, repo)["ok"]
    wt = rt.store.get("W1").worktree
    hermes_config.raw["skills"]["trusted_project_dirs"].append(f"  {wt}  ")  # the user's own copy
    _closed(rt, tools)
    shutil.rmtree(wt)
    assert _cleanup(tools, ref="W1", confirm=True)["workstreams"][0]["trust"] == "untrusted"
    assert hermes_config.trusted() == [str(repo), f"  {wt}  "]


# -- a failed write, a wait for the lock, and a rewritten entry ----------------------------------------------

def _own(wt: str) -> str:
    """How the plugin spells its own entry: Hermes resolves it to the worktree; no other writer spells it so."""
    return wt + "/."


def _hold_trust_lock(rt):
    import fcntl

    lock = rt.home / "plugin-data" / "workstreams" / "trust.lock"
    lock.parent.mkdir(parents=True, exist_ok=True)
    holder = open(lock, "a")
    fcntl.flock(holder, fcntl.LOCK_EX)
    return holder


def _start_while_the_lock_is_held(rt, hermes_config, repo, change) -> dict:
    """Starts W1 while another writer holds the trust lock, runs ``change`` once the start has looked at the
    list and is waiting for the lock, then lets the lock go."""
    looked = threading.Event()
    hermes_config.on_call = lambda name: looked.set() if name == "load_config" else None
    holder, result = _hold_trust_lock(rt), {}
    thread = threading.Thread(target=lambda: result.update(_start(_tools(rt), repo)))
    thread.start()
    try:
        assert looked.wait(5)
        time.sleep(0.3)  # past the first look, waiting for the lock
        change()
    finally:
        hermes_config.on_call = None
        holder.close()
        thread.join(10)
    assert not thread.is_alive()
    return result


def _trust_workers_done(timeout: float = 10) -> None:
    deadline = time.monotonic() + timeout
    while any(t.name.startswith("workstreams-trust") for t in threading.enumerate() if t.is_alive()):
        assert time.monotonic() < deadline, "a trust worker is still running"
        time.sleep(0.02)


@pytest.mark.parametrize("fault", ["raise", "noop"])
def test_d1_a_failed_trust_write_owns_nothing_the_user_adds_later(rt, hermes_config, repo, fault):
    _trust(hermes_config, repo)
    hermes_config.save_fault = fault
    tools = _tools(rt)
    out = _start(tools, repo)
    wt = rt.store.get("W1").worktree
    assert out["ok"] and hermes_config.trusted() == [str(repo)]
    assert any("couldn't add" in n for n in out["notes"])
    hermes_config.raw["skills"]["trusted_project_dirs"].append(wt)  # the user trusts it by hand
    _closed(rt, tools)
    shutil.rmtree(wt)
    [item] = _cleanup(tools, ref="W1", confirm=True)["workstreams"]
    assert hermes_config.trusted() == [str(repo), wt]
    assert item["trust"] == "left" and wt in item["trust_note"]


def test_d1_a_write_that_lands_despite_an_error_is_known_by_its_spelling(rt, hermes_config, repo):
    _trust(hermes_config, repo)
    hermes_config.save_fault = "raise-after"  # Hermes replaced the file, then failed (``_secure_file``)
    tools = _tools(rt)
    out = _start(tools, repo)
    wt = rt.store.get("W1").worktree
    assert out["ok"] and hermes_config.trusted() == [str(repo), _own(wt)]
    assert any(f"{wt} is in skills.trusted_project_dirs, as {repo} is" in n for n in out["notes"])
    _closed(rt, tools)
    shutil.rmtree(wt)
    [item] = _cleanup(tools, ref="W1", confirm=True)["workstreams"]
    assert item["trust"] == "untrusted" and hermes_config.trusted() == [str(repo)]


def test_d1_a_user_entry_in_the_canonical_spelling_is_never_the_plugins(rt, hermes_config, repo):
    _trust(hermes_config, repo)
    hermes_config.save_fault = "noop"  # Hermes's save returns without writing...
    calls: list[str] = []

    def user_adds_it_right_after_the_save(name: str) -> None:
        if name == "read_user_config_raw" and calls.count("save_config") == 1 and "user" not in calls:
            calls.append("user")  # ...and the user's `hermes skills trust` lands before the plugin looks again
            hermes_config.raw["skills"]["trusted_project_dirs"].append(rt.store.get("W1").worktree)
        calls.append(name)

    hermes_config.on_call = user_adds_it_right_after_the_save
    tools = _tools(rt)
    out = _start(tools, repo)
    hermes_config.on_call = None
    wt = rt.store.get("W1").worktree
    assert "user" in calls and out["ok"] and hermes_config.trusted() == [str(repo), wt]
    assert not any("is in skills.trusted_project_dirs, as" in n for n in out["notes"])
    _closed(rt, tools)
    shutil.rmtree(wt)
    [item] = _cleanup(tools, ref="W1", confirm=True)["workstreams"]
    assert hermes_config.trusted() == [str(repo), wt]
    assert item["trust"] == "left" and wt in item["trust_note"]


def test_d2a_main_untrusted_while_the_start_waits_for_the_lock(rt, hermes_config, repo):
    _trust(hermes_config, repo)
    out = _start_while_the_lock_is_held(rt, hermes_config, repo, lambda: _trust(hermes_config))
    assert out["ok"] and hermes_config.trusted() == []
    assert not any("is in skills.trusted_project_dirs" in n for n in out["notes"])
    assert any(f"{repo} is not in skills.trusted_project_dirs" in n for n in out["notes"])


def test_d2b_worktree_swapped_for_a_link_while_the_start_waits_for_the_lock(rt, hermes_config, repo, tmp_path):
    _trust(hermes_config, repo)
    other = tmp_path / "other-repo"
    git(tmp_path, "init", "-q", "-b", "main", str(other))

    def swap() -> None:
        wt = Path(rt.store.get("W1").worktree)
        wt.rename(tmp_path / "moved-away")
        wt.symlink_to(other, target_is_directory=True)

    out = _start_while_the_lock_is_held(rt, hermes_config, repo, swap)
    assert out["ok"] and hermes_config.trusted() == [str(repo)]
    assert any("outside" in n and "isn't trusted" in n for n in out["notes"])


def test_d3_a_held_hermes_config_lock_delays_a_start_only_briefly(rt, hermes_config, repo, monkeypatch):
    from hermes_workstreams import trust

    monkeypatch.setattr(trust, "TIMEOUT_S", 0.5, raising=False)
    _trust(hermes_config, repo)
    hermes_config.save_gate = threading.Event()  # save_config waits on Hermes's _CONFIG_LOCK
    tools, results = _tools(rt), {}
    try:
        for title in ("First", "Second"):
            thread = threading.Thread(target=lambda t=title: results.update({t: _start(tools, repo, t)}))
            began = time.monotonic()
            thread.start()
            thread.join(5)
            assert not thread.is_alive(), f"work_start ({title}) waited on the config save with no limit"
            assert time.monotonic() - began < 3
    finally:
        hermes_config.save_gate.set()
    _trust_workers_done()
    wt1, wt2 = rt.store.get("W1").worktree, rt.store.get("W2").worktree
    assert results["First"]["ok"] and results["Second"]["ok"]
    assert any(f"{wt1} may be in skills.trusted_project_dirs" in n for n in results["First"]["notes"])
    assert any("couldn't add" in n and "trust lock" in n for n in results["Second"]["notes"])
    assert hermes_config.trusted() == [str(repo), _own(wt1)]  # the first write landed late, recorded as the plugin's
    _closed(rt, tools)
    shutil.rmtree(wt1)
    [item] = _cleanup(tools, ref="W1", confirm=True)["workstreams"]
    assert item["trust"] == "untrusted" and hermes_config.trusted() == [str(repo)]
    assert wt2 not in hermes_config.trusted()


@pytest.mark.parametrize("spelling", ["trailing-slash", "padded", "tilde", "alias"])
def test_d4_a_rewritten_entry_stays_and_cleanup_says_so(rt, hermes_config, repo, tmp_path, monkeypatch, spelling):
    _trust(hermes_config, repo)
    tools = _tools(rt)
    assert _start(tools, repo)["ok"]
    wt = rt.store.get("W1").worktree
    monkeypatch.setenv("HOME", str(tmp_path))
    (tmp_path / "alias").symlink_to(repo, target_is_directory=True)
    rewritten = {"trailing-slash": wt + "/", "padded": f"  {wt}  ",
                 "tilde": "~/" + str(Path(wt).relative_to(tmp_path)),
                 "alias": str(tmp_path / "alias" / Path(wt).relative_to(repo))}[spelling]
    hermes_config.raw["skills"]["trusted_project_dirs"] = [str(repo), rewritten]
    _closed(rt, tools)
    shutil.rmtree(wt)
    dry = _cleanup(tools, ref="W1")
    assert dry["workstreams"][0]["trust"] == "left" and rewritten in dry["workstreams"][0]["trust_note"]
    assert dry["next"] != "Nothing to remove." and "trust_note" in dry["next"]
    for _ in range(2):  # the record stays, so a later cleanup still says it
        [item] = _cleanup(tools, ref="W1", confirm=True)["workstreams"]
        assert item["trust"] == "left" and rewritten in item["trust_note"]
        assert hermes_config.trusted() == [str(repo), rewritten]


# -- the entry names the worktree's place, and a recreated worktree keeps it --------------------------------

def test_the_entry_names_the_worktrees_place_not_where_its_path_pointed_before_the_wait(rt, hermes_config, repo,
                                                                                       tmp_path):
    _trust(hermes_config, repo)
    outside, moved, state = tmp_path / "outside", tmp_path / "moved", {}
    outside.mkdir()
    looked = threading.Event()

    def point_it_outside(name: str) -> None:  # at the start's first look
        if name == "load_config" and not state:
            state["wt"] = wt = Path(rt.store.get("W1").worktree)
            wt.rename(moved)
            wt.symlink_to(outside, target_is_directory=True)
            looked.set()

    hermes_config.on_call = point_it_outside
    holder, result = _hold_trust_lock(rt), {}
    thread = threading.Thread(target=lambda: result.update(_start(_tools(rt), repo)))
    thread.start()
    try:
        assert looked.wait(5)
        time.sleep(0.3)  # waiting for the lock
        state["wt"].unlink()
        moved.rename(state["wt"])  # put back before the start gets the lock
    finally:
        hermes_config.on_call = None
        holder.close()
        thread.join(10)
    wt = rt.store.get("W1").worktree
    assert result["ok"] and hermes_config.trusted() == [str(repo), _own(wt)]


def test_recreating_a_worktree_removed_by_hand_keeps_the_plugins_entry_its_own(rt, hermes_config, repo):
    _trust(hermes_config, repo)
    tools = _tools(rt)
    assert _start(tools, repo)["ok"]
    wt = rt.store.get("W1").worktree
    _closed(rt, tools)
    git(repo, "worktree", "remove", wt)  # by hand: the plugin's entry stays listed
    out = json.loads(tools.work_send({"ref": "W1", "text": "one more thing"}, session_id=COORD))
    assert out["ok"] and out["worktree_recreated"]["path"] == wt
    assert hermes_config.trusted() == [str(repo), _own(wt)]
    _closed(rt, tools)
    git(repo, "worktree", "remove", wt)
    [item] = _cleanup(tools, ref="W1", confirm=True)["workstreams"]
    assert item["trust"] == "untrusted" and hermes_config.trusted() == [str(repo)]


def test_a_failed_read_while_recreating_leaves_the_plugins_entry_its_own(rt, hermes_config, repo):
    _trust(hermes_config, repo)
    tools = _tools(rt)
    assert _start(tools, repo)["ok"]
    wt = rt.store.get("W1").worktree
    _closed(rt, tools)
    git(repo, "worktree", "remove", wt)
    hermes_config.read_fault = True  # the recreation can't read the list
    out = json.loads(tools.work_send({"ref": "W1", "text": "one more thing"}, session_id=COORD))
    assert out["ok"] and any(f"{wt} may be in skills.trusted_project_dirs" in n for n in out["notes"])
    assert hermes_config.trusted() == [str(repo), _own(wt)]
    _closed(rt, tools)
    git(repo, "worktree", "remove", wt)
    [item] = _cleanup(tools, ref="W1", confirm=True)["workstreams"]
    assert item["trust"] == "untrusted" and hermes_config.trusted() == [str(repo)]


# -- the trust step reads and saves the served profile's config ---------------------------------------------

@pytest.mark.parametrize("trusting", ["served", "process"])
def test_the_trust_step_reads_and_writes_the_config_of_the_profile_being_served(rt, hermes_config, repo,
                                                                                monkeypatch, trusting):
    """One gateway serves several profiles, and Hermes picks the profile's home per call with a context
    variable (``hermes_constants.set_hermes_home_override``); ``served`` stands for it here. Only the served
    profile's list may decide and change."""
    served = contextvars.ContextVar("served_home", default="process")
    configs = {"process": hermes_config, "served": type(hermes_config)()}
    module = sys.modules["hermes_cli.config"]
    for name in ("load_config", "read_user_config_raw", "save_config"):
        monkeypatch.setattr(module, name,
                            lambda *a, _name=name, **kw: getattr(configs[served.get()], _name)(*a, **kw))
    _trust(configs["served"], *([repo] if trusting == "served" else []))
    _trust(configs["process"], *([repo] if trusting == "process" else []))
    process_before = json.dumps(configs["process"].raw)
    tools = _tools(rt)
    token = served.set("served")
    try:
        out = _start(tools, repo)
        wt = rt.store.get("W1").worktree
        assert out["ok"]
        if trusting == "served":
            assert configs["served"].trusted() == [str(repo), _own(wt)]
            assert any(f"{wt} is in skills.trusted_project_dirs, as {repo} is" in n for n in out["notes"])
        else:
            assert configs["served"].trusted() == []
            assert any(f"{repo} is not in skills.trusted_project_dirs" in n for n in out["notes"])
        _closed(rt, tools)
        shutil.rmtree(wt)
        [item] = _cleanup(tools, ref="W1", confirm=True)["workstreams"]
        assert item.get("trust") == ("untrusted" if trusting == "served" else None), item
        assert configs["served"].trusted() == ([str(repo)] if trusting == "served" else [])
    finally:
        served.reset(token)
    assert json.dumps(configs["process"].raw) == process_before
