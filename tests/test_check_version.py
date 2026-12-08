"""scripts/check_version.py: a change to `workstreams/` raises the version above the base branch's. Real git in temp
repositories, as CI runs it: `--base HEAD^1` on a pull request's merge commit, `--base main` locally."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "check_version.py"


def git(cwd: Path, *args: str) -> str:
    done = subprocess.run(["git", "-C", str(cwd), "-c", "user.email=t@t", "-c", "user.name=t", *args],
                          capture_output=True, text=True, check=True)
    return done.stdout.strip()


def run(repo: Path, base: str) -> subprocess.CompletedProcess:
    return subprocess.run([sys.executable, str(SCRIPT), "--root", str(repo), "--base", base],
                          capture_output=True, text=True)


def write(repo: Path, path: str, text: str) -> None:
    (repo / path).parent.mkdir(parents=True, exist_ok=True)
    (repo / path).write_text(text)


def commit(repo: Path, message: str) -> None:
    git(repo, "add", "-A")
    git(repo, "commit", "-q", "-m", message)


@pytest.fixture()
def repo(tmp_path: Path) -> Path:
    repo = tmp_path / "repo"
    git(tmp_path, "init", "-q", "-b", "main", str(repo))
    write(repo, "workstreams/plugin.yaml", "name: workstreams\nversion: 0.2.10\n")
    write(repo, "workstreams/runtime.py", "A = 1\n")
    write(repo, "README.md", "readme\n")
    commit(repo, "0.2.10")
    return repo


def test_a_change_outside_the_package_needs_no_new_version(repo):
    git(repo, "switch", "-q", "-c", "docs")
    write(repo, "README.md", "better readme\n")
    commit(repo, "docs")
    done = run(repo, "main")
    assert done.returncode == 0, done.stderr
    assert "unchanged" in done.stdout


def test_a_package_change_with_a_higher_version_passes(repo):
    git(repo, "switch", "-q", "-c", "fix")
    write(repo, "workstreams/runtime.py", "A = 2\n")
    write(repo, "workstreams/plugin.yaml", "name: workstreams\nversion: 0.2.11\n")
    commit(repo, "fix")
    done = run(repo, "main")
    assert done.returncode == 0, done.stderr
    assert "rose from 0.2.10 to 0.2.11" in done.stdout


def test_a_package_change_without_a_new_version_names_the_fix(repo):
    git(repo, "switch", "-q", "-c", "fix")
    write(repo, "workstreams/runtime.py", "A = 2\n")
    commit(repo, "fix")
    done = run(repo, "main")
    assert done.returncode == 1
    assert "workstreams/runtime.py" in done.stderr
    assert "not above the 0.2.10" in done.stderr and "VERSION` in workstreams/tools.py" in done.stderr


def test_a_number_another_pull_request_took_first_fails_after_merging_main(repo):
    """Two pull requests each raised 0.2.10 to 0.2.11, a third merged 0.2.11 first, and each merged main and kept
    0.2.11."""
    git(repo, "switch", "-q", "-c", "pr-a")
    write(repo, "workstreams/runtime.py", "A = 45\n")
    write(repo, "workstreams/plugin.yaml", "name: workstreams\nversion: 0.2.11\n")
    commit(repo, "pr-a raises 0.2.10 to 0.2.11")
    git(repo, "switch", "-q", "main")
    write(repo, "workstreams/store.py", "B = 50\n")
    write(repo, "workstreams/plugin.yaml", "name: workstreams\nversion: 0.2.11\n")
    commit(repo, "pr-b merged as 0.2.11")
    git(repo, "switch", "-q", "pr-a")
    git(repo, "merge", "-q", "-X", "ours", "--no-edit", "main")

    local = run(repo, "main")
    assert local.returncode == 1
    assert "workstreams/runtime.py" in local.stderr and "not above the 0.2.11" in local.stderr

    # What CI checks out for the pull request: a merge commit whose first parent is main.
    git(repo, "switch", "-q", "--detach", "main")
    git(repo, "merge", "-q", "--no-ff", "--no-edit", "pr-a")
    ci = run(repo, "HEAD^1")
    assert ci.returncode == 1
    assert "not above the 0.2.11 HEAD^1 has" in ci.stderr


def test_uncommitted_and_untracked_package_files_count(repo):
    write(repo, "workstreams/threads.py", "B = 1\n")
    done = run(repo, "main")
    assert done.returncode == 1
    assert "workstreams/threads.py" in done.stderr


def test_a_base_that_cannot_be_read_is_a_finding_with_the_remedy(repo, tmp_path):
    shallow = tmp_path / "shallow"
    git(repo, "switch", "-q", "-c", "fix")
    write(repo, "workstreams/runtime.py", "A = 2\n")
    commit(repo, "fix")
    git(tmp_path, "clone", "-q", "--depth", "1", f"file://{repo}", str(shallow))
    done = run(shallow, "HEAD^1")
    assert done.returncode == 2
    assert "fetch-depth: 2" in done.stderr


def test_the_first_commit_of_a_new_repository_has_no_base_to_compare(tmp_path):
    """The first push to a recreated repository: CI runs `--base HEAD^1` on a commit with no parent."""
    first = tmp_path / "first"
    git(tmp_path, "init", "-q", "-b", "main", str(first))
    write(first, "workstreams/plugin.yaml", "name: workstreams\nversion: 0.2.10\n")
    commit(first, "first")
    done = run(first, "HEAD^1")
    assert done.returncode == 0, done.stderr
    ci = tmp_path / "ci"
    git(tmp_path, "clone", "-q", "--depth", "2", f"file://{first}", str(ci))  # actions/checkout, fetch-depth: 2
    assert run(ci, "HEAD^1").returncode == 0
    assert "the first commit" in done.stdout


def test_a_missing_base_still_fails_when_the_head_has_a_parent(repo):
    git(repo, "switch", "-q", "-c", "fix")
    write(repo, "workstreams/runtime.py", "A = 2\n")
    commit(repo, "fix")
    done = run(repo, "HEAD^2")
    assert done.returncode == 2


def test_a_shallow_clone_of_a_first_commit_is_not_taken_for_a_new_repository(tmp_path):
    """fetch-depth: 1 hides the parent too, and that checkout must still be told to fetch more."""
    origin = tmp_path / "origin"
    git(tmp_path, "init", "-q", "-b", "main", str(origin))
    write(origin, "workstreams/plugin.yaml", "name: workstreams\nversion: 0.2.10\n")
    commit(origin, "one")
    write(origin, "README.md", "two\n")
    commit(origin, "two")
    shallow = tmp_path / "shallow"
    git(tmp_path, "clone", "-q", "--depth", "1", f"file://{origin}", str(shallow))
    assert run(shallow, "HEAD^1").returncode == 2
