"""The one way the plugin starts a thread: ``start``, which names the profile the thread runs for.

A new thread starts with none of the context variables of the code that starts it, and Hermes keeps the home of
the profile a gateway serves in one (``hermes_constants.set_hermes_home_override``). In a plain ``threading.Thread``,
``get_hermes_home()`` and every config read answer for the profile that launched the gateway: the delivery thread
read the launching profile's settings, and the trust step read and saved its ``config.yaml``. Ruff's
TID251 (``pyproject.toml``) refuses ``threading.Thread`` anywhere else in the package.
"""

from __future__ import annotations

import contextvars
import threading
from collections.abc import Callable
from pathlib import Path
from typing import Literal, Protocol

CALLER: Literal["caller"] = "caller"
LAUNCHER: Literal["launcher"] = "launcher"


class Running(Protocol):
    name: str

    def is_alive(self) -> bool: ...

    def join(self, timeout: float | None = None) -> None: ...


def start(name: str, target: Callable[[], object], *,
          profile: Path | Literal["caller", "launcher"]) -> Running:
    """Run ``target`` on a daemon thread that sees ``profile``:

    - a home: that profile's, whoever starts the thread (a thread that outlives its starter, such as delivery);
    - ``CALLER``: a copy of the starter's context, its served profile included (work done on the starter's behalf);
    - ``LAUNCHER``: no context, so the home of the process itself (what the gateway's runtime lock and status use).
    """
    if isinstance(profile, str) and profile not in (CALLER, LAUNCHER):
        raise ValueError(f"profile is a home (a Path), CALLER or LAUNCHER, not {profile!r}")
    if profile == CALLER:
        context, run = contextvars.copy_context(), target
    elif profile == LAUNCHER:
        context, run = contextvars.Context(), target
    else:
        home = Path(profile)

        def run() -> object:
            from hermes_constants import set_hermes_home_override

            set_hermes_home_override(home)
            return target()

        context = contextvars.Context()
    thread = threading.Thread(target=context.run, args=(run,), name=name, daemon=True)
    thread.start()
    return thread
