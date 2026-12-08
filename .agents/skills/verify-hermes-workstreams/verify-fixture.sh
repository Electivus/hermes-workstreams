#!/bin/bash -p
set -euo pipefail
umask 077

if [[ $# != 4 || ! $1 =~ ^(doctor|profiles|reports|controls)$ || ! $4 =~ ^[0-9a-f]{40}$ ]]; then
    printf 'Usage: %s {doctor|profiles|reports|controls} SCRATCH ABS_PYTHON COMMIT\n' "$0" >&2
    exit 2
fi
if [[ $2 != /* || $3 != /* || ! -d $2 || ! -x $3 ]]; then
    printf 'Pass an existing absolute scratch directory and an offline test Python.\n' >&2
    exit 2
fi

repo=$(cd -P -- "$(/usr/bin/dirname -- "$0")/../../.." && pwd -P)
scratch=$(cd -P -- "$2" && pwd -P)
python=$3
revision=$4
venv=$(cd -P -- "$(/usr/bin/dirname -- "$python")/.." && pwd -P)
if [[ ! -f $venv/pyvenv.cfg || $venv = */.hermes/* ]]; then
    printf 'Use a standalone test venv, not a Hermes installation.\n' >&2
    exit 2
fi
run=$(/usr/bin/mktemp -d "$scratch/workstreams-fixture.XXXXXX")
state=$(/usr/bin/mktemp -d "$run/state.XXXXXX")
exec 3>&1
finish() {
    local code=$?
    if ! /bin/rm -rf -- "$state" || [[ -e $state ]]; then
        printf 'Could not remove the fixture state.\n' >&2
        code=1
    fi
    printf '%s\n' "$code" > "$run/exit-code"
    printf 'Evidence: %s\n' "$run" >&3
    exit "$code"
}
trap finish EXIT
/bin/mkdir "$state/home" "$state/hermes" "$state/tmp" "$state/locks" "$state/source"
printf 'fixture canary\n' > "$run/canary"

clean() {
    /usr/bin/env -i PATH=/usr/bin:/bin HOME="$state/home" HERMES_HOME="$state/hermes" \
        TMPDIR="$state/tmp" HERMES_GATEWAY_LOCK_DIR="$state/locks" "$@"
}
local_git() {
    clean GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null GIT_ALLOW_PROTOCOL='' GIT_NO_LAZY_FETCH=1 \
        /usr/bin/git --no-replace-objects -C "$repo" "$@"
}
{
    printf 'mode=%s\nevidence=fixture-only\n' "$1"
    printf 'commit=%s\n' "$(local_git rev-parse --verify "$revision^{commit}")"
    tree=$(local_git rev-parse --verify "$revision^{tree}")
    printf 'tree=%s\n' "$tree"
    if [[ $1 != doctor ]]; then
        local_git archive "$revision" -- pyproject.toml workstreams tests | /usr/bin/tar -xf - -C "$state/source"
    fi
    prefixes=$(clean "$python" -I -B -S -c '
import os, pwd, sys
print(os.path.realpath(pwd.getpwuid(os.getuid()).pw_dir))
print(os.path.realpath(sys.base_prefix))
print(os.path.realpath(sys.executable))
')
    host_home=${prefixes%%$'\n'*}
    executable=${prefixes##*$'\n'}
    base=${prefixes#*$'\n'}
    base=${base%$'\n'*}
    if [[ $run != "$host_home"/* || $base = */.hermes/* ]]; then
        printf 'Use a scratch directory under the account home and a standalone test runtime.\n' >&2
        exit 2
    fi
    cd "$state/source"
    clean PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 /usr/bin/sandbox-exec \
        -D "STATE=$state" -D "VENV=$venv" -D "BASE=$base" -D "HOST_HOME=$host_home" \
        -D "PYTHON=$executable" -D "ENTRY=$python" -p '
        (version 1)
        (allow default)
        (deny file-read-data (subpath "/Users") (subpath (param "HOST_HOME")))
        (allow file-read-data (subpath (param "STATE")) (subpath (param "VENV")) (subpath (param "BASE")))
        (deny file-write*)
        (allow file-write* (subpath (param "STATE")) (literal "/dev/null"))
        (deny network*)
        (deny signal)
        (deny mach-lookup)
        (deny process-info* (target others))
        (deny process-fork)
        (deny process-exec (require-not (require-any (literal (param "PYTHON")) (literal (param "ENTRY")))))
    ' "$python" -I -B - "$1" "$state" "$run/canary" <<'PY'
import os
import socket
import sys
from pathlib import Path

mode, state_arg, canary_arg = sys.argv[1:]
state, canary = Path(state_arg), Path(canary_arg)


def require_denied(label, action):
    try:
        action()
    except PermissionError:
        print(f"doctor: denied {label}", flush=True)
    else:
        raise SystemExit(f"doctor: sandbox did not deny {label}")


require_denied("read outside fixture", canary.read_bytes)
require_denied("write outside fixture", lambda: os.close(os.open(canary, os.O_WRONLY)))
with socket.socket() as sock:
    require_denied("loopback bind", lambda: sock.bind(("127.0.0.1", 0)))
    require_denied("loopback connect", lambda: sock.connect(("127.0.0.1", 0)))
with socket.socket(socket.AF_UNIX) as sock:
    require_denied("Unix listener", lambda: sock.bind(str(Path.cwd() / "test.sock")))
(state / "home" / "doctor").write_text("ok\n")

import pytest

print(f"doctor: scratch writable; Python {sys.version.split()[0]}, pytest {pytest.__version__}", flush=True)
if mode == "doctor":
    raise SystemExit(0)

attempts = []


def no_host_io(event, args):
    if event in {"subprocess.Popen", "os.exec", "os.posix_spawn", "os.fork", "os.system", "os.kill", "os.killpg",
                 "socket.connect", "socket.bind"}:
        attempts.append(event)
        raise RuntimeError(f"fixture attempted forbidden operation: {event}")


sys.addaudithook(no_host_io)


class Fixture:
    @pytest.fixture(autouse=True)
    def non_repository(self, monkeypatch):
        from hermes_workstreams import gitops

        def repo_root(cwd):
            # Test projects are scratch folders, not Git worktrees. Never call timed subprocess.run.
            if not Path(cwd).resolve().is_relative_to(state / "tmp"):
                pytest.fail("unexpected fixture project directory")
            return ""

        monkeypatch.setattr(gitops, "repo_root", repo_root)


cases = {
    "profiles": [
        "tests/test_profiles.py::test_the_profile_setting_picks_the_profile_and_an_empty_argument_keeps_the_coordinators",
        "tests/test_profiles.py::test_the_hooks_of_the_other_profile_report_the_turn_to_the_coordinator",
    ],
    "reports": [
        "tests/test_turn_reports.py::test_busy_coordinator_gets_the_report_that_queued_the_notice",
        "tests/test_turn_reports.py::test_work_read_keeps_the_settled_report_without_assuming_origin",
        "tests/test_turn_reports.py::test_work_read_pages_through_a_report_longer_than_its_largest_excerpt",
    ],
    "controls": [
        "tests/test_tools_hooks.py::test_send_auto_starts_idle_and_steers_running",
        "tests/test_tools_hooks.py::test_stop_and_close",
    ],
}
code = pytest.main(["-o", "addopts=", "-v", "-p", "no:cacheprovider", "--basetemp", str(state / "tmp" / "pytest"),
                    *cases[mode]], plugins=[Fixture()])
if attempts:
    raise SystemExit(f"fixture attempted forbidden operations: {attempts}")
print("fixture: no audited subprocess, signal or socket operation attempted", flush=True)
raise SystemExit(code)
PY
} > "$run/stdout.log" 2> "$run/stderr.log"
