"""Which Hermes profile a workstream's session runs in.

A profile is a Hermes home: the root (``default``) or ``<root>/profiles/<name>``. One gateway serves every profile of a
root, and each profile loads its own copy of this plugin, whose hooks fire for the sessions of that profile only.

A workstream in another profile than its coordinator keeps its row in the coordinator's registry, with the home its
session runs in (``Workstream.home``). The other profile's registry gets one row of its own: a link from the session to
the coordinator's home (``Store.link``). The hooks of that profile's copy follow the link (``Runtime.locate``) once the
coordinator's registry confirms it (``store.claims``).
"""

from __future__ import annotations

import importlib
import re
from pathlib import Path
from typing import Any

# Hermes's profile id grammar (``hermes_constants.PROFILE_ID_RE``); ``default`` names the root.
NAME = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")
DEFAULT = "default"
PLUGIN = "workstreams"


def root_of(home: Path | str) -> Path:
    """The Hermes root that holds the profile at ``home``."""
    home = Path(home)
    return home.parent.parent if home.parent.name == "profiles" else home


def name_of(home: Path | str) -> str:
    home = Path(home)
    return home.name if home.parent.name == "profiles" else DEFAULT


def same(a: Path | str, b: Path | str) -> bool:
    return Path(a).resolve() == Path(b).resolve()


def of_root(home: Path | str, served: Path | str) -> bool:
    """``home`` is a profile of the root that holds ``served``: the root, or ``<root>/profiles/<name>``."""
    root, real = root_of(served).resolve(), Path(home).resolve()
    expected = root if Path(home) in (root, root_of(served)) else root / "profiles" / Path(home).name
    if real != expected or not (real == root or (real.parent == root / "profiles" and NAME.fullmatch(real.name))):
        return False
    registry = real / "plugin-data" / PLUGIN / "workstreams.db"
    files = [real / "config.yaml", registry, *(Path(f"{registry}-{ext}") for ext in ("wal", "shm", "journal"))]
    return all(path == path.resolve() for path in files)


def target(value: Any, served: Path) -> tuple[Path | None, str | None]:
    """(home, refusal) for the profile ``value`` names, seen from the coordinator's profile at ``served``. The home is
    None for the coordinator's own profile (no value, ``""``, or a name of the profile ``served`` is). Every refusal
    comes before anything exists: a name that isn't a profile's, a profile folder that isn't in this root, a profile
    without a ``config.yaml``, or one whose config doesn't enable this plugin (its hooks would report nothing)."""
    if value is None or (isinstance(value, str) and not value.strip()):
        return None, None
    name = value.strip() if isinstance(value, str) else ""
    if not NAME.match(name):
        return None, (f"profile must be a Hermes profile name (lowercase letters, digits, '-' or '_'); got"
                      f" {value!r}")
    root = root_of(served)
    home = root if name == DEFAULT else root / "profiles" / name
    if name == name_of(served):
        return None, None
    if not of_root(home, served):
        return None, (f"profile {name!r} or its config or registry resolves outside its expected path;"
                      " nothing was started")
    if not (home / "config.yaml").is_file():
        return None, (f"no Hermes profile {name!r}: {home} has no config.yaml (create it with `hermes profile create"
                      f" {name}`); nothing was started")
    try:
        enabled = plugin_enabled(home)
    except Exception as exc:  # noqa: BLE001 - a config it can't read can't show the plugin enabled
        return None, f"couldn't read profile {name!r}'s config.yaml ({type(exc).__name__}: {exc}); nothing was started"
    if not enabled:
        return None, (f"the {PLUGIN} plugin isn't enabled in profile {name!r}, so that profile's hooks wouldn't report"
                      f" the workstream's turns here; enable it with `hermes -p {name} plugins enable {PLUGIN}`;"
                      " nothing was started")
    return home.resolve(), None


def plugin_enabled(home: Path) -> bool:
    """``home``'s config.yaml lists this plugin in ``plugins.enabled`` and not in ``plugins.disabled`` (which wins)."""
    config = importlib.import_module("hermes_cli.config")
    raw = config.read_user_config_raw(Path(home) / "config.yaml")
    plugins = raw.get("plugins") if isinstance(raw, dict) else None
    if not isinstance(plugins, dict):
        return False

    def names(value: Any) -> set[str]:
        return {v for v in value if isinstance(v, str)} if isinstance(value, list) else set()

    return PLUGIN in names(plugins.get("enabled")) and PLUGIN not in names(plugins.get("disabled"))
