"""The manifest and the code agree: what plugin.yaml declares is what register() registers.
(``hermes plugins validate`` checks the same, but needs a Hermes install; this runs in CI.)"""

from __future__ import annotations

from pathlib import Path

import yaml

import hermes_workstreams

ROOT = Path(__file__).resolve().parents[1] / "workstreams"


class FakeCtx:
    def __init__(self) -> None:
        self.tools: dict[str, dict] = {}
        self.hooks: list[str] = []
        self.commands: list[str] = []
        self.unload: list = []

    def register_tool(self, *, name, toolset, schema, handler, **_):
        assert schema["name"] == name and callable(handler) and toolset == "workstreams"
        self.tools[name] = schema

    def register_hook(self, name, callback, **_):
        assert callable(callback)
        self.hooks.append(name)

    def register_command(self, name, handler, **_):
        self.commands.append(name)

    def on_unload(self, callback):
        self.unload.append(callback)

    def get_config(self, key, default=None):
        return default

    def session_cwd(self):
        return ""


def test_manifest_matches_registrations():
    manifest = yaml.safe_load((ROOT / "plugin.yaml").read_text())
    ctx = FakeCtx()
    hermes_workstreams.register(ctx)
    assert sorted(ctx.tools) == sorted(manifest["provides_tools"])
    assert sorted(ctx.hooks) == sorted(manifest["provides_hooks"])
    assert ctx.commands == ["workstreams"] and ctx.unload


def test_versions_agree():
    manifest = yaml.safe_load((ROOT / "plugin.yaml").read_text())
    pyproject = (ROOT.parent / "pyproject.toml").read_text()
    from hermes_workstreams.tools import VERSION

    assert manifest["version"] == VERSION
    assert f'version = "{VERSION}"' in pyproject


def test_the_installed_folder_carries_the_license():
    """A subfolder install checks out only ``workstreams/``, so the MIT notice must be there too, the same text."""
    manifest = yaml.safe_load((ROOT / "plugin.yaml").read_text())
    pyproject = (ROOT.parent / "pyproject.toml").read_text()

    assert (ROOT / "LICENSE").read_bytes() == (ROOT.parent / "LICENSE").read_bytes()
    assert manifest["license"] == "MIT" and 'license = "MIT"' in pyproject


def test_tool_schemas_are_well_formed():
    ctx = FakeCtx()
    hermes_workstreams.register(ctx)
    for name, schema in ctx.tools.items():
        params = schema["parameters"]
        assert params["type"] == "object"
        assert set(params.get("required", [])) <= set(params["properties"]), name
        assert len(schema["description"]) > 40, name
