"""threads.start: every plugin thread names the profile it runs for, and ruff refuses a plain ``threading.Thread``
in the package. A plain thread starts with no context variables, so it read and saved the launching profile's
config instead of the served one's: the delivery thread and the trust worker."""

from __future__ import annotations

import subprocess
import sys
from contextvars import ContextVar
from pathlib import Path
from types import ModuleType

import pytest

from hermes_workstreams import threads

ROOT = Path(__file__).resolve().parents[1]
LAUNCH, SERVED, OTHER = Path("/homes/launch"), Path("/homes/served"), Path("/homes/other")


@pytest.fixture()
def served(monkeypatch: pytest.MonkeyPatch) -> ContextVar:
    """``hermes_constants`` as the plugin uses it: the served profile's home in a context variable, the launching
    profile's when nothing set it."""
    override = ContextVar("hermes_home_override", default=LAUNCH)
    constants = ModuleType("hermes_constants")
    constants.__dict__.update(get_hermes_home=override.get, set_hermes_home_override=override.set)
    monkeypatch.setitem(sys.modules, "hermes_constants", constants)
    return override


def _seen_from_a_thread(served: ContextVar, profile, starter_serves: Path = SERVED) -> tuple[Path, str]:
    marker = ContextVar("starter_marker", default="unset")
    seen: dict = {}

    def target() -> None:
        from hermes_constants import get_hermes_home

        seen["home"], seen["marker"] = get_hermes_home(), marker.get()

    token, mark = served.set(starter_serves), marker.set("starter's")
    try:
        threads.start("workstreams-test", target, profile=profile).join(5)
    finally:
        served.reset(token)
        marker.reset(mark)
    return seen["home"], seen["marker"]


def test_a_thread_for_a_home_sees_that_home_whoever_starts_it(served):
    assert _seen_from_a_thread(served, OTHER) == (OTHER, "unset")


def test_a_thread_for_the_caller_sees_the_profile_its_starter_serves(served):
    assert _seen_from_a_thread(served, threads.CALLER) == (SERVED, "starter's")


def test_a_thread_for_the_launcher_sees_the_launching_home(served):
    assert _seen_from_a_thread(served, threads.LAUNCHER) == (LAUNCH, "unset")


def test_the_profile_must_be_named(served):
    with pytest.raises(TypeError):
        threads.start("workstreams-test", lambda: None)  # type: ignore[call-arg]
    with pytest.raises(ValueError, match="CALLER or LAUNCHER"):
        threads.start("workstreams-test", lambda: None, profile="/homes/served")  # type: ignore[arg-type]


def _ruff(source: str, as_path: str) -> subprocess.CompletedProcess:
    pytest.importorskip("ruff")
    return subprocess.run([sys.executable, "-m", "ruff", "check", "--no-cache", "--output-format", "concise",
                           "--select", "TID251", "--stdin-filename", as_path, "-"],
                          input=source, capture_output=True, text=True, cwd=ROOT)


# The lines that shipped each mistake, verbatim: runtime.py from 0.1.0 until the delivery thread took the served
# profile, and trust.py before its worker did.
DELIVERY_25 = '''import threading


class Runtime:
    def start(self) -> None:
        self._thread = threading.Thread(target=self._loop, name=f"workstreams-delivery:{self.home.name}",
                                        daemon=True)
        self._thread.start()
'''
TRUST_23 = '''import threading


def _bounded(run):
    worker = threading.Thread(target=run, name="workstreams-trust", daemon=True)
    worker.start()
'''


@pytest.mark.parametrize(("source", "path", "line"), [(DELIVERY_25, "workstreams/runtime.py", 6),
                                                      (TRUST_23, "workstreams/trust.py", 5)])
def test_ruff_refuses_the_plain_threads_that_shipped_and_names_the_helper(source, path, line):
    done = _ruff(source, path)
    assert done.returncode == 1, done.stdout + done.stderr
    assert f"{path}:{line}:" in done.stdout
    message = "TID251 `threading.Thread` is banned: start a plugin thread with workstreams/threads.py start("
    assert message in done.stdout


def test_ruff_leaves_tests_and_scripts_their_threads():
    for path in ("tests/test_x.py", "scripts/live_x.py", "workstreams/threads.py"):
        done = _ruff(TRUST_23, path)
        assert done.returncode == 0, (path, done.stdout)
