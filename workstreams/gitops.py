"""Git helpers: the repository a folder is in, a worktree of its own for a workstream, and the checks
that decide when that worktree and its branch may go.

Removal is narrow on purpose: ``git worktree remove`` without ``--force`` (git itself refuses a dirty
worktree), and the branch deleted only while it still points at the commit the checks looked at.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
from dataclasses import dataclass
from pathlib import Path

WORKTREES_DIR = ".worktrees"
BRANCH_PREFIX = "ws/"


def _git(cwd: str, *args: str, timeout: float = 30) -> subprocess.CompletedProcess:
    return subprocess.run(["git", "-C", cwd, *args], capture_output=True, text=True, timeout=timeout,
                          stdin=subprocess.DEVNULL)


def _out(cwd: str, *args: str, timeout: float = 30) -> str | None:
    """Stripped stdout of a git command that succeeded; None when it failed or couldn't run."""
    try:
        done = _git(cwd, *args, timeout=timeout)
    except (OSError, subprocess.TimeoutExpired):
        return None
    return done.stdout.strip() if done.returncode == 0 else None


def repo_root(cwd: str) -> str:
    return _out(cwd, "rev-parse", "--show-toplevel") or ""


def main_checkout(cwd: str) -> str:
    """The primary checkout of the repository ``cwd`` is in (the folder holding its common ``.git``), also from
    inside a linked worktree; ``""`` when there is none, as for a bare repository or a separate git dir."""
    common = _out(cwd, "rev-parse", "--path-format=absolute", "--git-common-dir")
    if not common or Path(common).name != ".git":
        return ""
    return str(Path(common).parent.resolve())


def slug(text: str, limit: int = 32) -> str:
    value = re.sub(r"[^a-z0-9]+", "-", (text or "").lower()).strip("-")
    return (value[:limit].strip("-")) or "work"


class WorktreeError(Exception):
    pass


def _err(done: subprocess.CompletedProcess) -> str:
    return (done.stderr or done.stdout or f"git exited {done.returncode}").strip()[:500]


def add_worktree(root: str, ref: str, title: str) -> tuple[str, str]:
    """``<root>/.worktrees/<ref>-<slug>`` on a new branch ``ws/<ref>-<slug>``; returns (path, branch).
    ``.worktrees/`` goes in ``.git/info/exclude`` so the main checkout never shows it as untracked."""
    name = f"{ref.lower()}-{slug(title)}"
    path = Path(root) / WORKTREES_DIR / name
    branch = f"{BRANCH_PREFIX}{name}"
    _add(root, str(path), branch)
    return str(path), branch


def _add(root: str, path: str, branch: str, start: str = "") -> None:
    done = _git(root, "worktree", "add", "-b", branch, path, *([start] if start else []))
    if done.returncode != 0:
        raise WorktreeError(_err(done))
    _exclude(root, f"{WORKTREES_DIR}/")


def _exclude(root: str, pattern: str) -> None:
    common = _git(root, "rev-parse", "--git-common-dir")
    if common.returncode != 0:
        return
    git_dir = Path(common.stdout.strip())
    if not git_dir.is_absolute():
        git_dir = Path(root) / git_dir
    exclude = git_dir / "info" / "exclude"
    try:
        exclude.parent.mkdir(parents=True, exist_ok=True)
        current = exclude.read_text() if exclude.exists() else ""
        if pattern not in current.splitlines():
            exclude.write_text(current + ("" if current.endswith("\n") or not current else "\n") + pattern + "\n")
    except OSError:
        pass


# -- the default branch ------------------------------------------------------------------------------------

def has_origin(root: str) -> bool:
    return _out(root, "remote", "get-url", "origin") is not None


def _commit(root: str, ref: str) -> str:
    return _out(root, "rev-parse", "--verify", "--quiet", f"{ref}^{{commit}}") or ""


def default_branch(root: str) -> str:
    """Where merged work lands and new work starts: origin's HEAD (``origin/main``), else a local main/master."""
    head = _out(root, "symbolic-ref", "--quiet", "--short", "refs/remotes/origin/HEAD")
    if head and _commit(root, head):
        return head
    for ref in ("origin/main", "origin/master", "main", "master"):
        if _commit(root, ref):
            return ref
    return ""


def refresh_default(root: str) -> str:
    """``default_branch`` after fetching it from origin (best effort: offline, the last fetch counts).
    Fetching one branch updates its remote-tracking ref and touches nothing else."""
    base = default_branch(root)
    if base.startswith("origin/") and has_origin(root):
        _out(root, "fetch", "--quiet", "--no-tags", "origin", base[len("origin/"):], timeout=60)
    return base


# -- the state of a worktree and its branch ------------------------------------------------------------

def listed_worktrees(root: str) -> dict[str, str] | None:
    """Registered worktrees: resolved path -> checked-out branch (``refs/heads/...``, ``""`` when detached).
    None when git couldn't be asked (no repository there, no git, a timeout)."""
    text = _out(root, "worktree", "list", "--porcelain")
    if text is None:
        return None
    found: dict[str, str] = {}
    path = ""
    for line in text.splitlines():
        if line.startswith("worktree "):
            path = str(Path(line[len("worktree "):]).resolve())
            found[path] = ""
        elif line.startswith("branch ") and path:
            found[path] = line[len("branch "):]
    return found


def worktrees(root: str) -> dict[str, str]:
    """``listed_worktrees``, empty when git couldn't be asked (for checks where unknown means keep)."""
    return listed_worktrees(root) or {}


def dirty(path: str) -> str:
    """``""`` when the worktree has no modified, staged or untracked files; else what git saw."""
    text = _out(path, "status", "--porcelain=v1", "--untracked-files=all")
    if text is None:
        return "couldn't read its git status"
    if not text:
        return ""
    lines = text.splitlines()
    return f"{len(lines)} uncommitted or untracked file(s), e.g. {lines[0][3:]}"


def branch_tip(root: str, branch: str) -> str:
    return _commit(root, f"refs/heads/{branch}")


def has_branch(root: str, branch: str) -> bool | None:
    """True/False: the local branch exists or not; None: git couldn't say."""
    try:
        done = _git(root, "show-ref", "--verify", "--quiet", f"refs/heads/{branch}")
    except (OSError, subprocess.TimeoutExpired):
        return None
    return {0: True, 1: False}.get(done.returncode)


def is_ancestor(root: str, commit: str, of: str) -> bool:
    try:
        return _git(root, "merge-base", "--is-ancestor", commit, of).returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


def contained(root: str, base: str, commit: str) -> bool:
    """Merging ``commit`` into ``base`` changes nothing: its changes are already there (a squash merge)."""
    try:
        done = _git(root, "merge-tree", "--write-tree", base, commit)
    except (OSError, subprocess.TimeoutExpired):
        return False
    if done.returncode != 0 or not done.stdout.strip():
        return False
    return done.stdout.split()[0] == (_out(root, "rev-parse", f"{base}^{{tree}}") or "-")


def remote_branch_gone(root: str, branch: str) -> bool | None:
    """True: origin has no such branch; False: it has; None: no origin, or it couldn't be asked."""
    if not has_origin(root):
        return None
    try:
        done = _git(root, "ls-remote", "--exit-code", "--heads", "origin", f"refs/heads/{branch}", timeout=30)
    except (OSError, subprocess.TimeoutExpired):
        return None
    return {0: False, 2: True}.get(done.returncode)


def _gh(root: str, *args: str, timeout: float = 30) -> subprocess.CompletedProcess | None:
    exe = shutil.which("gh")
    if not exe:
        return None
    env = {**os.environ, "GH_PROMPT_DISABLED": "1", "NO_COLOR": "1"}
    try:
        return subprocess.run([exe, *args], cwd=root, capture_output=True, text=True, timeout=timeout,
                              stdin=subprocess.DEVNULL, env=env)
    except (OSError, subprocess.TimeoutExpired):
        return None


def merged_prs(root: str, branch: str, into: str) -> list[dict] | None:
    """Pull requests from ``branch`` merged into the branch named ``into`` (``gh pr list``); None when gh
    isn't there or failed. A PR merged anywhere else (a staging or feature branch) doesn't count."""
    if not into:
        return []
    done = _gh(root, "pr", "list", "--head", branch, "--base", into, "--state", "merged", "--limit", "20",
               "--json", "number,url,headRefOid,baseRefName")
    if done is None or done.returncode != 0:
        return None
    try:
        rows = json.loads(done.stdout or "[]")
    except json.JSONDecodeError:
        return None
    if not isinstance(rows, list):
        return None
    return [r for r in rows if isinstance(r, dict) and r.get("baseRefName") == into]


def merged(root: str, branch: str, tip: str, base: str) -> tuple[bool, str]:
    """Is ``branch`` (at ``tip``) merged into the default branch ``base``? ``(yes, how it was decided)`` or
    ``(no, why not)``.

    ``git branch --merged`` misses squash merges, so it asks, in order: a pull request into the default
    branch, merged, whose head is this tip (gh); the tip being in the default branch; and the remote
    branch being gone while merging the tip into the default branch would change nothing."""
    prs = merged_prs(root, branch, base.split("/", 1)[1] if base.startswith("origin/") else base)
    for pr in prs or ():
        head = str(pr.get("headRefOid") or "")
        if head and (head == tip or is_ancestor(root, tip, head)):
            return True, f"pull request #{pr.get('number')} merged into {pr.get('baseRefName')}"
    if base and is_ancestor(root, tip, base):
        return True, f"its commits are in {base}"
    if base and remote_branch_gone(root, branch) and contained(root, base, tip):
        return True, f"its remote branch is gone and its changes are in {base}"
    detail = "no merged pull request has its last commit" if prs is not None else "gh didn't answer"
    return False, f"its branch {branch} is not merged into {base or 'the default branch'} ({detail})"


@dataclass
class Removal:
    removed_worktree: bool
    removed_branch: bool
    error: str = ""


def remove(root: str, path: str, branch: str, tip: str) -> Removal:
    """Remove a clean worktree (never ``--force``), then its branch only if it still points at ``tip``."""
    if not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", tip or "") or not tip.strip("0"):
        # update-ref -d treats an all-zero old value as "don't check": never pass one
        return Removal(False, False, f"no commit to check {branch} against")
    try:
        done = _git(root, "worktree", "remove", path)
    except (OSError, subprocess.TimeoutExpired) as exc:
        return Removal(False, False, f"git worktree remove: {type(exc).__name__}")
    if done.returncode != 0:
        return Removal(False, False, _err(done))
    try:
        done = _git(root, "update-ref", "-d", f"refs/heads/{branch}", tip)
    except (OSError, subprocess.TimeoutExpired) as exc:
        return Removal(True, False, f"git update-ref: {type(exc).__name__}")
    return Removal(True, done.returncode == 0, "" if done.returncode == 0 else _err(done))


def recreate_worktree(root: str, path: str, branch: str) -> tuple[str, str]:
    """A removed worktree back at ``path``, on a fresh branch from the up-to-date default branch.
    Returns (new branch, the ref it started from)."""
    if not root or not os.path.isdir(root):
        raise WorktreeError(f"its repository {root or '(unknown)'} is gone")
    if os.path.exists(path):
        raise WorktreeError(f"{path} exists")
    base = refresh_default(root)
    if not base:
        raise WorktreeError("no default branch (origin/HEAD, main or master) to start from")
    _out(root, "worktree", "prune")  # forget a worktree folder deleted by hand, so its path is free again
    new = fresh_branch(root, branch)
    _add(root, path, new, base)
    return new, base


def fresh_branch(root: str, branch: str) -> str:
    """``<branch>-r2``, ``-r3``, ...: the first name that is neither a local branch nor one on origin."""
    stem = re.sub(r"-r\d+$", "", branch) or f"{BRANCH_PREFIX}work"
    for n in range(2, 1000):
        name = f"{stem}-r{n}"
        if _commit(root, f"refs/heads/{name}") or _commit(root, f"refs/remotes/origin/{name}"):
            continue
        if remote_branch_gone(root, name) is False:  # on origin, though never fetched here
            continue
        return name
    raise WorktreeError(f"no free branch name after {stem}-r999")
