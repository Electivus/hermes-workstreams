#!/usr/bin/env python3
"""Fail if a tracked file is one the repository never wants: secrets, databases, or a large file.

Run by the `check-forbidden` job of CI. It mirrors the push ruleset in
.github/repository-policy.json, which GitHub turns off when a repository becomes public.
"""
import os
import subprocess
import sys

DB_SUFFIXES = (".db", ".sqlite", ".sqlite3", ".db-wal", ".db-shm")
KEY_SUFFIXES = (".pem", ".key", ".p12", ".pfx")
MAX_BYTES = 1024 * 1024


def problem(path):
    name = os.path.basename(path).lower()
    if name == ".env" or name.startswith(".env."):
        return "environment file"
    if name.endswith(DB_SUFFIXES):
        return "database file"
    if name.endswith(KEY_SUFFIXES):
        return "key or certificate file"
    if os.path.isfile(path) and not os.path.islink(path) and os.path.getsize(path) > MAX_BYTES:
        return "file over 1 MiB"
    return None


def main():
    listing = subprocess.run(["git", "ls-files", "-z"], check=True, capture_output=True).stdout
    found = [(p, why) for p in listing.decode().split("\0") if p for why in [problem(p)] if why]
    for path, why in found:
        print(f"forbidden: {path} ({why})")
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())
