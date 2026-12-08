"""Every tool, with the options that read a setting left out, works through the settings API Hermes gives a plugin.

Hermes's ``ctx.get_config`` refuses some keys before it reads anything (``model`` is a core root), with a
``ValueError`` on every call. A setting read strictly with such a key refuses every call that omits the option:
``work_start`` without ``model`` did. The ``rt`` fixture's settings refuse those keys as Hermes does
(``conftest.host_get_config``). With ``HERMES_AGENT_SRC`` naming a Hermes checkout whose dependencies the running
Python has, the same calls also run through Hermes's own ``PluginContext.get_config`` on a scratch ``HERMES_HOME``.
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
from conftest import HOST_RESERVED_ROOTS, host_get_config

from hermes_workstreams.runtime import DEFAULTS, Runtime
from hermes_workstreams.tools import Tools

COORD = "local-coord"


def _creates(gw):
    return [kw for name, kw in gw.calls if name == "create_session" and not kw.get("hidden")]


def _every_tool_with_options_left_out(rt, gw, tmp_path):
    """Start two, hit the limit, close one, wake it, clean up, list: each call leaves out every option a setting
    stands in for. Returns what each answered."""
    tools = Tools(lambda: rt, lambda: str(tmp_path))
    out = {}
    out["start"] = json.loads(tools.work_start({"title": "One", "instructions": "x", "cwd": str(tmp_path)},
                                               session_id=COORD))
    out["second"] = json.loads(tools.work_start({"title": "Two", "instructions": "y", "cwd": str(tmp_path)},
                                                session_id=COORD))
    out["over"] = json.loads(tools.work_start({"title": "Three", "instructions": "z", "cwd": str(tmp_path)},
                                              session_id=COORD))
    out["close"] = json.loads(tools.work_close({"ref": "W1"}, session_id=COORD))
    out["send"] = json.loads(tools.work_send({"ref": "W1", "text": "more"}, session_id=COORD))
    out["cleanup"] = json.loads(tools.work_cleanup({}, session_id=COORD))
    out["list"] = json.loads(tools.work_list({}, session_id=COORD))
    return out


def _assert_the_settings_were_read_and_nothing_refused(out, gw):
    assert out["start"]["ok"] and out["second"]["ok"], out
    assert not any(c.get("model") or c.get("provider") or c.get("reasoning") for c in _creates(gw))
    assert not out["over"]["ok"] and "(limit 2)" in out["over"]["error"], out["over"]  # max_running was read
    assert out["close"]["ok"], out["close"]
    assert out["send"]["ok"], out["send"]  # waking a closed one reads max_running too
    assert out["cleanup"]["ok"] and out["cleanup"]["cleanup_after_hours"] == 0.5, out["cleanup"]
    assert out["list"]["ok"] and out["list"]["limit_running"] == 2, out["list"]


def test_every_tool_works_with_its_options_left_out_through_the_hosts_key_rules(rt, fake_gateway, tmp_path):
    rt.test_settings.update(max_running=2, cleanup_after_hours=0.5)
    _assert_the_settings_were_read_and_nothing_refused(_every_tool_with_options_left_out(rt, fake_gateway, tmp_path),
                                                       fake_gateway)


def test_the_hosts_key_rules_refuse_model_on_every_read():
    """The stand-in refuses what Hermes refuses, so the suite meets the refusal the real gateway gives."""
    get = host_get_config({"model": "m", "max_running": 2})
    with pytest.raises(ValueError):
        get("model", "")
    assert get("max_running", 3) == 2
    assert "model" in HOST_RESERVED_ROOTS and not set(DEFAULTS) & HOST_RESERVED_ROOTS


def test_no_tool_reads_a_model_or_provider_setting_and_work_start_takes_the_profiles_model(fake_gateway, tmp_path):
    """The plugin has no default model of its own. Even where a config could hand over ``model`` and
    ``provider``, no tool asks for them, and a work_start without ``model`` leaves the model to the profile."""
    asked: list[str] = []
    settings = {"model": "m", "provider": "p", "max_running": 2, "cleanup_after_hours": 0.5}

    def get_config(key, default=None):
        asked.append(key)
        return settings.get(key, default)

    rt = Runtime(tmp_path / "home", settings=get_config, gateway=fake_gateway, start_thread=False)
    _assert_the_settings_were_read_and_nothing_refused(_every_tool_with_options_left_out(rt, fake_gateway, tmp_path),
                                                       fake_gateway)
    assert "max_running" in asked and not {"model", "provider"} & set(asked), asked
    assert (rt.store.get("W1").model, rt.store.get("W1").provider) == ("", "")


# -- Hermes's own get_config (opt-in) ------------------------------------------------------------------------------


@pytest.fixture()
def hermes_get_config(monkeypatch, tmp_path):
    """``PluginContext.get_config`` of the Hermes checkout ``HERMES_AGENT_SRC`` names, on a scratch ``HERMES_HOME``
    whose ``config.yaml`` holds this plugin's settings. Modules it imports from that checkout are dropped after."""
    src = os.environ.get("HERMES_AGENT_SRC", "")
    if not src:
        pytest.skip("HERMES_AGENT_SRC names no Hermes checkout")
    home = tmp_path / "hermes-home"
    home.mkdir()
    (home / "config.yaml").write_text("plugins:\n  enabled: [workstreams]\n  entries:\n    workstreams:\n"
                                      "      settings:\n        max_running: 2\n        cleanup_after_hours: 0.5\n")
    monkeypatch.setenv("HERMES_HOME", str(home))
    for name in [n for n in sys.modules if n == "hermes_cli" or n.startswith("hermes_cli.")]:
        monkeypatch.delitem(sys.modules, name)  # the suite's stand-in for hermes_cli.config
    monkeypatch.syspath_prepend(src)
    before = set(sys.modules)
    try:
        from hermes_cli.plugins_context import PluginContext
    except ImportError as exc:
        pytest.skip(f"Hermes at {src} can't be imported here: {exc}")
    try:
        yield PluginContext(SimpleNamespace(name="workstreams", key="workstreams"), None).get_config
    finally:
        root = str(Path(src).resolve())
        for name in set(sys.modules) - before:
            if str(getattr(sys.modules[name], "__file__", "") or "").startswith(root):
                del sys.modules[name]


def test_every_tool_works_with_its_options_left_out_through_hermes_own_get_config(hermes_get_config, fake_gateway,
                                                                                    tmp_path):
    with pytest.raises(ValueError):
        hermes_get_config("model", "")  # what made work_start without model refuse
    assert hermes_get_config("max_running", 3) == 2
    rt = Runtime(tmp_path / "home", settings=hermes_get_config, gateway=fake_gateway, start_thread=False)
    _assert_the_settings_were_read_and_nothing_refused(_every_tool_with_options_left_out(rt, fake_gateway, tmp_path),
                                                       fake_gateway)


def test_the_stand_in_refuses_exactly_what_hermes_refuses(hermes_get_config):
    keys = [*DEFAULTS, "Model", "model.default", "settings", "plugins", "security.x", "a/b", "a..b", "", "_x",
            "retry.policy", "endpoint"]
    stand_in = host_get_config({})

    def refuses(get, key):
        try:
            get(key, None)
        except ValueError:
            return True
        return False

    assert {k: refuses(stand_in, k) for k in keys} == {k: refuses(hermes_get_config, k) for k in keys}
