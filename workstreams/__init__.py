"""hermes-workstreams: a chat starts and steers persistent Hermes sessions of its own.

See README.md. ``register(ctx)`` wires the coordinator tools, the lifecycle hooks and the
``/workstreams`` command; the per-profile runtime (registry + delivery thread) starts lazily, or once the gateway
is up when updates are pending.
"""

from __future__ import annotations

import logging
import os
import sqlite3
from typing import Any

from . import hooks as hooks_mod
from . import texts
from . import tools as tools_mod
from .runtime import Runtime, current_home, deliver_after_boot, runtime_for, shutdown_all
from .store import Undecided

logger = logging.getLogger("hermes.plugins.workstreams")


def register(ctx: Any) -> None:
    def settings(key: str, default: Any) -> Any:
        return ctx.get_config(key, default)

    def runtime() -> Runtime:
        return runtime_for(current_home(), settings)

    def session_cwd() -> str:
        try:
            return str(ctx.session_cwd() or "")
        except Exception as exc:  # a folder it couldn't read is no folder: work_start refuses
            raise Undecided(f"the chat's folder couldn't be read ({type(exc).__name__}: {exc}); pass cwd, or try"
                            " again") from exc

    tools_mod.register(ctx, tools_mod.Tools(runtime, session_cwd))
    hooks_mod.register(ctx, hooks_mod.Hooks(runtime))

    def command(raw_args: str = "", session_id: str = "", **_: Any) -> str:
        rt = runtime()
        try:
            rt, sid, me = rt.locate(session_id)
            coord = me.coordinator_sid if me is not None else sid
        except Undecided as exc:  # a chat it can't place is no chat without workstreams
            return f"Couldn't list this chat's workstreams: {exc}."
        except sqlite3.Error as exc:
            return f"Couldn't list this chat's workstreams: the registry couldn't be opened ({exc}); try again."
        rows = rt.store.for_coordinator(coord, include_closed="all" in (raw_args or "").split())
        if not rows:
            return "No workstreams in this chat. Ask for a long task and the agent can start one (work_start)."
        return "\n".join(
            f"• {texts.line(w, worktree_gone=bool(w.worktree) and not os.path.isdir(w.worktree))}"
            f"  →  @session:{w.session_id}" for w in rows)

    ctx.register_command("workstreams", command, description="List this chat's workstreams (add 'all' for closed)",
                         args_hint="[all]")
    ctx.on_unload(shutdown_all)
    try:
        deliver_after_boot(current_home(), settings)
    except Exception:  # a failed check leaves delivery to the first hook, as before
        logger.warning("workstreams: pending updates not checked at load", exc_info=True)
