"""scripts/check_forbidden.py: the CI job that replaces the push ruleset on a public repository.

Real git in temp repositories, as CI runs it (from the repository root). A parity test reads the push ruleset in
.github/repository-policy.json, so adding a pattern there without teaching the script fails here."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "check_forbidden.py"
POLICY = ROOT / ".github" / "repository-policy.json"
MIB = 1024 * 1024


def git(cwd: Path, *args: str) -> None:
    subprocess.run(["git", "-C", str(cwd), "-c", "user.email=t@t", "-c", "user.name=t", *args],
                   capture_output=True, text=True, check=True)


def check(repo: Path, files: dict[str, bytes | str]) -> subprocess.CompletedProcess:
    git(repo.parent, "init", "-q", "-b", "main", str(repo))
    for name, content in files.items():
        target = repo / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(content if isinstance(content, bytes) else content.encode())
    git(repo, "add", "-A")
    return subprocess.run([sys.executable, str(SCRIPT)], cwd=repo, capture_output=True, text=True)


FORBIDDEN = [
    ".env", "config/.env", ".env.local", "a/b/.env.production",
    "state.db", "a/state.sqlite", "a/b/state.sqlite3", "state.db-wal", "x/state.db-shm",
    "cert.pem", "a/id.key", "a/b/bundle.p12", "bundle.pfx",
]
HARMLESS = [
    "README.md", "env.txt", ".envrc", "docs/environment.md", "a/dbfile.txt", "sqlite.md", "key.pem.txt",
    "keys/readme.md", "monkey", "a/.env-example/readme.md",
]


@pytest.mark.parametrize("path", FORBIDDEN)
def test_a_forbidden_path_fails_at_the_root_and_nested(tmp_path, path):
    done = check(tmp_path / "repo", {path: "x", "README.md": "ok"})
    assert done.returncode == 1
    assert f"forbidden: {path} (" in done.stdout


def test_harmless_neighbours_of_every_pattern_pass(tmp_path):
    done = check(tmp_path / "repo", {path: "x" for path in HARMLESS})
    assert done.returncode == 0, done.stdout
    assert done.stdout == ""


def test_the_size_limit_is_one_mib_exactly(tmp_path):
    at_limit = check(tmp_path / "at", {"data/blob.bin": b"0" * MIB})
    assert at_limit.returncode == 0, at_limit.stdout
    over = check(tmp_path / "over", {"data/blob.bin": b"0" * (MIB + 1)})
    assert over.returncode == 1
    assert "forbidden: data/blob.bin (file over 1 MiB)" in over.stdout


def test_an_untracked_forbidden_file_is_not_the_trees_business(tmp_path):
    repo = tmp_path / "repo"
    assert check(repo, {"README.md": "ok"}).returncode == 0
    (repo / ".env").write_text("x")
    done = subprocess.run([sys.executable, str(SCRIPT)], cwd=repo, capture_output=True, text=True)
    assert done.returncode == 0


def test_every_finding_is_listed_not_only_the_first(tmp_path):
    done = check(tmp_path / "repo", {".env": "x", "a/k.pem": "x", "b/s.db": "x"})
    assert done.returncode == 1
    assert done.stdout.count("forbidden:") == 3


def sample_for(pattern: str) -> list[str]:
    """Paths the ruleset pattern must catch: `**/NAME` at the root and nested, `*.ext` the same."""
    name = pattern.removeprefix("**/").replace("*", "x")
    return [name, f"nested/dir/{name}"]


def push_ruleset_patterns() -> list[str]:
    policy = json.loads(POLICY.read_text())
    (push,) = [r for r in policy["rulesets"] if r["target"] == "push"]
    patterns: list[str] = []
    for rule in push["rules"]:
        params = rule["parameters"]
        patterns += params.get("restricted_file_paths", []) + params.get("restricted_file_extensions", [])
    return patterns


def test_the_script_catches_everything_the_push_ruleset_restricts(tmp_path):
    patterns = push_ruleset_patterns()
    assert patterns
    files = {path: "x" for pattern in patterns for path in sample_for(pattern)}
    done = check(tmp_path / "repo", files)
    listed = {line.split()[1] for line in done.stdout.splitlines()}
    assert listed == set(files), sorted(set(files) - listed)


def test_the_push_ruleset_caps_files_at_the_size_the_script_enforces():
    policy = json.loads(POLICY.read_text())
    (push,) = [r for r in policy["rulesets"] if r["target"] == "push"]
    (size,) = [r for r in push["rules"] if r["type"] == "max_file_size"]
    assert size["parameters"]["max_file_size"] == 1


def test_ci_runs_the_script_in_a_job_named_check_forbidden():
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text()
    job = ci.split("  check-forbidden:\n", 1)[1].split("\n  result:", 1)[0]
    assert "name: check-forbidden" in job
    assert "run: python3 scripts/check_forbidden.py" in job
    assert "persist-credentials: false" in job
