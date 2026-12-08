"""No ``scripts/live_*.py`` run deletes or writes over anything that existed before it started, and the scripts on the
user's gateway run on the profile ``HERMES_HOME`` names, never on one they pick themselves.

Each script runs as its own process in a sandbox: ``HOME``, ``HERMES_HOME`` and ``TMPDIR`` under ``tmp_path``, and a
``hermes`` first on ``PATH`` that only writes down how it was called and fails, so no run reaches a real Hermes. A run
stops at that first ``hermes`` call, after it made its folder."""

from __future__ import annotations

import json
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
LIVE = sorted(SCRIPTS.glob("live_*.py"))
ON_THE_USERS_GATEWAY = ["live_check.py", "live_smoke.py", "live_tools.py"]
FAKE_HERMES = """#!/bin/sh
printf '%s|%s\\n' "$HERMES_HOME" "$*" >> "$HERMES_CALLS"
exit 1
"""


def sandbox(tmp_path: Path, *, hermes_home: bool = True) -> tuple[dict[str, str], Path]:
    bin_dir, calls = tmp_path / "bin", tmp_path / "hermes-calls.log"
    bin_dir.mkdir()
    (bin_dir / "hermes").write_text(FAKE_HERMES)
    (bin_dir / "hermes").chmod(0o755)
    for name in ("home", "hermes-home", "tmp"):
        (tmp_path / name).mkdir()
    git_dir = str(Path(shutil.which("git") or "/usr/bin/git").parent)
    env = {"PATH": f"{bin_dir}:{git_dir}:/usr/bin:/bin", "HOME": str(tmp_path / "home"),
           "TMPDIR": str(tmp_path / "tmp"), "HERMES_CALLS": str(calls), "PYTHONDONTWRITEBYTECODE": "1"}
    if hermes_home:
        env["HERMES_HOME"] = str(tmp_path / "hermes-home")
    return env, calls


def run_script(script: Path, env: dict[str, str], *args: str) -> subprocess.CompletedProcess:
    return subprocess.run([sys.executable, str(script), *args], capture_output=True, text=True,
                          env=env, cwd=env["TMPDIR"], timeout=120, stdin=subprocess.DEVNULL)


def snapshot(folder: Path) -> dict[str, tuple]:
    """Every entry below ``folder``: its inode and, for a file, its bytes. An entry deleted and made again, even with
    the same bytes, has a new inode."""
    entries = {}
    for path in sorted(folder.rglob("*")):
        content = path.read_bytes() if path.is_file() and not path.is_symlink() else None
        entries[str(path.relative_to(folder))] = (path.lstat().st_ino, content)
    return entries


def assert_kept_and_one_run_added(folder: Path, before: dict[str, tuple], done: subprocess.CompletedProcess) -> None:
    after = snapshot(folder)
    changed = sorted(name for name, entry in before.items() if after.get(name) != entry)
    assert not changed, f"deleted or written over: {changed[:10]}; {done.stderr[-1500:]}"
    added = {Path(name).parts[0] for name in after.keys() - before.keys()}
    assert len(added) == 1, (added, done.stderr[-1500:])
    run = (folder / added.pop()).resolve()
    assert run.is_dir() and f"run folder: {run}\n" in done.stdout, done.stdout[-1500:]


@pytest.mark.parametrize("kind", ["someone's folder", "a copy of an earlier run's folder", "a link to that copy"])
@pytest.mark.parametrize("script", LIVE, ids=[p.name for p in LIVE])
def test_nothing_in_an_existing_folder_is_deleted_or_written_over(tmp_path, script, kind):
    env, _calls = sandbox(tmp_path)
    kept = tmp_path / "kept"
    if kind == "someone's folder":
        kept.mkdir()
    else:
        run_script(script, env, "--dir", str(tmp_path / "earlier"))
        shutil.copytree(tmp_path / "earlier", kept, symlinks=True)
    (kept / "notes.txt").write_text("keep me\n")
    target = kept
    if kind == "a link to that copy":
        target = tmp_path / "link"
        target.symlink_to(kept, target_is_directory=True)
    before = snapshot(kept)
    done = run_script(script, env, "--dir", str(target))
    assert_kept_and_one_run_added(kept, before, done)
    assert target.is_symlink() == (kind == "a link to that copy")


@pytest.mark.parametrize("script", LIVE, ids=[p.name for p in LIVE])
def test_the_same_command_again_leaves_the_earlier_run_alone(tmp_path, script):
    env, _calls = sandbox(tmp_path)
    folder = tmp_path / "scratch"
    run_script(script, env, "--dir", str(folder))
    before = snapshot(folder)
    done = run_script(script, env, "--dir", str(folder))
    assert_kept_and_one_run_added(folder, before, done)


@pytest.mark.parametrize("script", ON_THE_USERS_GATEWAY)
def test_scripts_on_the_users_gateway_need_hermes_home(tmp_path, script):
    env, calls = sandbox(tmp_path, hermes_home=False)
    folder = tmp_path / "scratch"
    done = run_script(SCRIPTS / script, env, "--dir", str(folder))
    assert done.returncode != 0 and "HERMES_HOME" in done.stderr, done.stderr[-2000:]
    assert not folder.exists() and not calls.exists()
    assert not (tmp_path / "home" / ".hermes").exists()


def an_earlier_run(tmp_path: Path, home: Path) -> Path:
    """The folder of a run on ``home``'s profile that stopped before cleaning up, as the scripts write it."""
    run = tmp_path / "scratch" / "live-run"
    run.mkdir(parents=True)
    (run / "run.json").write_text(json.dumps({"hermes_home": str(home), "coordinator": "local-earlier"}))
    return run


@pytest.mark.parametrize("script", ON_THE_USERS_GATEWAY)
def test_clean_needs_hermes_home(tmp_path, script):
    env, calls = sandbox(tmp_path, hermes_home=False)
    run = an_earlier_run(tmp_path, tmp_path / "hermes-home")
    before = snapshot(run)
    done = run_script(SCRIPTS / script, env, "--clean", str(run))
    assert done.returncode != 0 and "HERMES_HOME" in done.stderr, done.stderr[-2000:]
    assert snapshot(run) == before and not calls.exists()
    assert not (tmp_path / "home" / ".hermes").exists()


@pytest.mark.parametrize("script", ON_THE_USERS_GATEWAY)
def test_clean_refuses_a_run_of_another_profile(tmp_path, script):
    env, calls = sandbox(tmp_path)
    run = an_earlier_run(tmp_path, tmp_path / "other-profile")
    done = run_script(SCRIPTS / script, env, "--clean", str(run))
    assert done.returncode != 0 and str(tmp_path / "other-profile") in done.stderr, done.stderr[-2000:]
    assert not calls.exists()
    assert not (tmp_path / "hermes-home" / "plugin-data").exists()


@pytest.mark.parametrize("script", ON_THE_USERS_GATEWAY)
@pytest.mark.parametrize("home_parts, pin", [(("root",), "-p default "), (("root", "profiles", "ws-test"), "")])
def test_sessions_are_deleted_on_the_profile_the_chats_were_made_in(tmp_path, script, home_parts, pin):
    """A root home is pinned to ``default``, as the gateway client pins its attach: without the pin the CLI follows
    the root's sticky ``active_profile`` and deletes in another profile."""
    env, calls = sandbox(tmp_path)
    home = tmp_path.joinpath(*home_parts)
    call = (f"import runpy, pathlib; runpy.run_path({str(SCRIPTS / script)!r})['hermes']"
            f"(pathlib.Path({str(home)!r}), 'sessions', 'delete', 'local-x', '--yes')")
    subprocess.run([sys.executable, "-c", call], env=env, cwd=env["TMPDIR"], check=True, timeout=60,
                   stdin=subprocess.DEVNULL)
    assert calls.read_text() == f"{home}|{pin}sessions delete local-x --yes\n"
