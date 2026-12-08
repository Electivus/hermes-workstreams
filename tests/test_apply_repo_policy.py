"""scripts/apply_repo_policy.py: a public repository gets no push ruleset, the policy requires `check-forbidden`,
and nothing writes under `--dry-run`. The real `gh()` runs; only the subprocess under it is replaced."""

from __future__ import annotations

import importlib.util
import json
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "apply_repo_policy.py"
POLICY = ROOT / ".github" / "repository-policy.json"
RULESETS = "repos/Electivus/example/rulesets?includes_parents=false&targets=branch,tag,push&per_page=100"


@pytest.fixture
def applier():
    spec = importlib.util.spec_from_file_location("apply_repo_policy", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def run_applier(applier, monkeypatch, visibility, *flags, policy=None):
    """Every `gh api` command the applier ran, as (method, path, body)."""
    commands = []

    def fake_run(cmd, input=None, capture_output=None, text=None):
        assert cmd[:2] == ["gh", "api"], cmd
        method, path = cmd[3], cmd[4]
        commands.append((method, path, json.loads(input) if input else None))
        if method == "GET" and path == RULESETS:
            out = []
        elif method == "GET":
            out = {"visibility": visibility}
        else:
            out = None
        return subprocess.CompletedProcess(cmd, 0, json.dumps(out) if out is not None else "", "")

    monkeypatch.setattr(applier.subprocess, "run", fake_run)
    monkeypatch.setattr(sys, "argv", ["apply_repo_policy.py", "Electivus/example", *flags])
    if policy is not None:
        path = Path(policy)
        monkeypatch.setattr(applier, "POLICY", path)
    assert applier.main() == 0
    return commands


def created(commands):
    return [body["target"] for method, path, body in commands if method == "POST" and path.endswith("/rulesets")]


def test_public_repository_gets_no_push_ruleset(applier, monkeypatch, capsys):
    commands = run_applier(applier, monkeypatch, "public")
    assert created(commands) == ["branch", "tag"]
    out = capsys.readouterr().out
    assert "ruleset skipped (push rulesets exist only in private repositories): Block secrets" in out


def test_private_repository_still_gets_the_push_ruleset(applier, monkeypatch):
    assert created(run_applier(applier, monkeypatch, "private")) == ["branch", "tag", "push"]


@pytest.mark.parametrize("visibility", ["public", "private"])
def test_dry_run_only_reads(applier, monkeypatch, capsys, visibility):
    commands = run_applier(applier, monkeypatch, visibility, "--dry-run")
    assert {method for method, _, _ in commands} == {"GET"}
    out = capsys.readouterr().out
    assert "[dry-run] POST repos/Electivus/example/rulesets" in out
    assert ("ruleset created: Block secrets and runtime files" in out) is (visibility == "private")
    assert ("ruleset skipped" in out) is (visibility == "public")


def test_dry_run_reads_visibility_before_it_writes_anything(applier, monkeypatch):
    commands = run_applier(applier, monkeypatch, "private", "--dry-run")
    assert commands[0] == ("GET", "repos/Electivus/example", None)


def test_the_default_branch_ruleset_requires_ci_and_check_forbidden_from_github_actions():
    policy = json.loads(POLICY.read_text())
    (branch,) = [r for r in policy["rulesets"] if r["target"] == "branch"]
    (checks,) = [r for r in branch["rules"] if r["type"] == "required_status_checks"]
    required = checks["parameters"]["required_status_checks"]
    assert {c["context"] for c in required} == {"CI", "check-forbidden"}
    assert {c["context"]: c.get("integration_id") for c in required}["check-forbidden"] == 15368


def test_the_applied_settings_keep_a_merged_pull_requests_branch(applier, monkeypatch):
    commands = run_applier(applier, monkeypatch, "public")
    (settings,) = [body for method, path, body in commands if method == "PATCH"]
    assert settings["delete_branch_on_merge"] is False


def test_the_policy_sets_no_visibility():
    assert not {"visibility", "private"} & json.loads(POLICY.read_text())["repository"].keys()


@pytest.mark.parametrize("key,value", [("visibility", "public"), ("private", False)])
def test_a_policy_that_sets_visibility_is_refused_before_any_call(applier, monkeypatch, tmp_path, key, value):
    policy = json.loads(POLICY.read_text())
    policy["repository"][key] = value
    changed = tmp_path / "policy.json"
    changed.write_text(json.dumps(policy))
    calls = []
    monkeypatch.setattr(applier, "gh", lambda *a, **k: calls.append(a) or {"visibility": "public"})
    monkeypatch.setattr(applier, "POLICY", changed)
    monkeypatch.setattr(sys, "argv", ["apply_repo_policy.py", "Electivus/example"])
    with pytest.raises(SystemExit, match="no script changes a repository's visibility"):
        applier.main()
    assert [c for c in calls if c[0] != "GET"] == []
