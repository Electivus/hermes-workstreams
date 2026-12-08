"""A change to the plugin package raises its version above the base branch's.

    python scripts/check_version.py --base origin/main     # locally, before opening or updating a PR
    python scripts/check_version.py --base HEAD^1          # CI, on a pull request's merge commit (fetch-depth: 2)

Pull requests that each raise the version from the same `main` ship as the same number: three pull requests once
all merged as 0.2.11, so that number names three different builds. When `workstreams/` differs from where this
branch left the base (committed, staged, unstaged or untracked), the version in `workstreams/plugin.yaml` must be
above the one the base has now. That `tools.VERSION` and `pyproject.toml` say the same is
`tests/test_manifest.py::test_versions_agree`.

Exit 0: unchanged package, a version above the base's, or the repository's first commit (the first push to a new
repository; a shallow clone is never taken for one). 1: the version to raise. 2: the base or a version can't be
read (in CI, check out with `fetch-depth: 2`; locally, `git fetch origin`).
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
from pathlib import Path

PACKAGE = "workstreams"
MANIFEST = f"{PACKAGE}/plugin.yaml"
VERSION_LINE = re.compile(r"^version:\s*[\"']?(\d+(?:\.\d+)*)[\"']?\s*$", re.M)


class Unreadable(Exception):
    pass


def _git(root: Path, *args: str) -> str:
    done = subprocess.run(["git", "-C", str(root), *args], capture_output=True, text=True)
    if done.returncode != 0:
        raise Unreadable(f"git {' '.join(args)}: {done.stderr.strip() or done.stdout.strip()}")
    return done.stdout


def _is_first_commit(root: Path) -> bool:
    """A root commit in a full clone. A shallow clone also shows no parent, and that one must still fail."""
    if _git(root, "rev-parse", "--is-shallow-repository").strip() != "false":
        return False
    return len(_git(root, "rev-list", "--parents", "-n", "1", "HEAD").split()) == 1


def _version(text: str, where: str) -> tuple[int, ...]:
    found = VERSION_LINE.search(text)
    if not found:
        raise Unreadable(f"no numeric `version:` line in {where}")
    return tuple(int(part) for part in found.group(1).split("."))


def _shown(version: tuple[int, ...]) -> str:
    return ".".join(map(str, version))


def check(root: Path, base: str) -> tuple[int, str]:
    try:
        try:
            base_sha = _git(root, "rev-parse", "--verify", "--quiet", f"{base}^{{commit}}").strip()
        except Unreadable:
            if _is_first_commit(root):
                return 0, f"check_version: HEAD is the first commit, so there is no base to compare with {base}"
            raise
        fork = _git(root, "merge-base", base_sha, "HEAD").strip()
        changed = set(_git(root, "diff", "--name-only", fork, "--", PACKAGE).split())
        changed |= set(_git(root, "ls-files", "--others", "--exclude-standard", "--", PACKAGE).split())
        if not changed:
            return 0, f"check_version: {PACKAGE}/ unchanged since {base} ({base_sha[:12]}); no version to raise"
        before = _version(_git(root, "show", f"{base_sha}:{MANIFEST}"), f"{MANIFEST} at {base}")
        now = _version((root / MANIFEST).read_text(), MANIFEST)
    except (Unreadable, OSError) as exc:
        return 2, (f"check_version: can't compare with {base}: {exc}. Fetch the base first (CI: actions/checkout "
                   "with fetch-depth: 2; locally: git fetch origin).")
    if now > before:
        return 0, (f"check_version: {PACKAGE}/ changed since {base} ({base_sha[:12]}) and its version rose from "
                   f"{_shown(before)} to {_shown(now)}")
    files = ", ".join(sorted(changed)[:5]) + (", ..." if len(changed) > 5 else "")
    return 1, (f"check_version: {PACKAGE}/ changed since {base} ({base_sha[:12]}: {files}), but its version is "
               f"{_shown(now)}, not above the {_shown(before)} {base} has. Raise `version` in {MANIFEST}, "
               f"`VERSION` in {PACKAGE}/tools.py and `version` in pyproject.toml above {_shown(before)}; "
               "another pull request may have taken the number you picked.")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--base", required=True, help="the base branch's commit: origin/main locally, HEAD^1 in CI")
    ap.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1], help="the repository")
    args = ap.parse_args()
    code, message = check(args.root, args.base)
    print(message, file=sys.stderr if code else sys.stdout)
    return code


if __name__ == "__main__":
    raise SystemExit(main())
