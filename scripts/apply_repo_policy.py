"""Apply .github/repository-policy.json to a GitHub repository with the gh CLI (idempotent).

    python scripts/apply_repo_policy.py Electivus/hermes-workstreams [--dry-run]

Needs `gh` logged in as a repository admin. Rulesets are matched by name: an existing one is
replaced, a missing one created. A public repository takes no push ruleset, so it is skipped there (the
`check-forbidden` job of CI does that work). Paid Advanced Security features are never turned on here.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path
from typing import Any

POLICY = Path(__file__).resolve().parents[1] / ".github" / "repository-policy.json"


def gh(method: str, path: str, body: dict | None = None, *, dry: bool = False) -> Any:
    cmd = ["gh", "api", "-X", method, path, "-H", "Accept: application/vnd.github+json"]
    if dry and method != "GET":
        print(f"[dry-run] {method} {path} {json.dumps(body)[:200] if body else ''}")
        return None
    if body is not None:
        cmd += ["--input", "-"]
    done = subprocess.run(cmd, input=json.dumps(body) if body is not None else None, capture_output=True,
                          text=True)
    if done.returncode != 0:
        raise SystemExit(f"{method} {path} failed: {done.stderr.strip() or done.stdout.strip()}")
    return json.loads(done.stdout) if done.stdout.strip() else None


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("repo", help="owner/name")
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()
    policy = json.loads(POLICY.read_text())
    base = f"repos/{a.repo}"
    dry = a.dry_run

    public = gh("GET", base)["visibility"] == "public"  # read first: a failed read changes nothing

    repo = dict(policy["repository"])
    topics = repo.pop("topics", None)
    if visibility_keys := sorted({"visibility", "private"} & repo.keys()):
        raise SystemExit(f"{POLICY.name} sets {', '.join(visibility_keys)}: "
                         "no script changes a repository's visibility")
    gh("PATCH", base, repo, dry=dry)
    if topics is not None:
        gh("PUT", f"{base}/topics", {"names": topics}, dry=dry)
    print("repository settings: ok")

    gh("PUT", f"{base}/actions/permissions", policy["actions"], dry=dry)
    if policy["actions"].get("allowed_actions") == "selected":
        gh("PUT", f"{base}/actions/permissions/selected-actions", policy["allowed_actions"], dry=dry)
    gh("PUT", f"{base}/actions/permissions/workflow", policy["workflow"], dry=dry)
    print("actions policy: ok")

    listed = gh("GET", f"{base}/rulesets?includes_parents=false&targets=branch,tag,push&per_page=100") or []
    existing = {r["name"]: r["id"] for r in listed}
    for ruleset in policy.get("rulesets", []):
        if public and ruleset["target"] == "push":
            print(f"ruleset skipped (push rulesets exist only in private repositories): {ruleset['name']}")
            continue
        if ruleset["name"] in existing:
            gh("PUT", f"{base}/rulesets/{existing[ruleset['name']]}", ruleset, dry=dry)
            print(f"ruleset updated: {ruleset['name']}")
        else:
            gh("POST", f"{base}/rulesets", ruleset, dry=dry)
            print(f"ruleset created: {ruleset['name']}")

    security = policy.get("security", {})
    if security.get("vulnerability_alerts"):
        gh("PUT", f"{base}/vulnerability-alerts", dry=dry)
    if security.get("automated_security_fixes"):
        gh("PUT", f"{base}/automated-security-fixes", dry=dry)
    print("dependabot alerts and security updates: ok")
    return 0


if __name__ == "__main__":
    sys.exit(main())
