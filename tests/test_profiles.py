"""A workstream can run in another Hermes profile than its coordinator.

One gateway serves every profile of a Hermes root, and each profile loads its own copy of the plugin, whose hooks
fire for that profile's sessions only. Here two runtimes stand for the two copies: ``coord`` serves the root
(``default``), where the coordinator chat runs, and ``worker`` serves ``profiles/worker``. Each profile has its own
fake gateway (the sessions it holds), its own ``config.yaml`` and its own registry; Hermes's config calls follow the
served home, a context variable that ``hermes_constants.set_hermes_home_override`` sets.
"""

from __future__ import annotations

import json
import sqlite3
import subprocess
import sys
import time
from contextlib import closing, contextmanager
from contextvars import ContextVar
from pathlib import Path
from types import ModuleType, SimpleNamespace

import pytest
from conftest import HERMES_TITLE_MAX, FakeGateway, FakeHermesConfig, host_get_config

from hermes_workstreams import runtime as runtime_mod
from hermes_workstreams.gateway_client import GatewayError
from hermes_workstreams.hooks import Hooks
from hermes_workstreams.runtime import Runtime, data_dir
from hermes_workstreams.tools import Tools

COORD = "coord-chat"


def _key(home: Path | str) -> str:
    return str(Path(home).resolve())


@pytest.fixture()
def world(tmp_path, monkeypatch, hermes_config):
    root = tmp_path / "hermes"
    worker = root / "profiles" / "worker"
    other = root / "profiles" / "other"
    for home in (root, worker, other):
        home.mkdir(parents=True)
        (home / "config.yaml").write_text("model: {}\n")
    root_key = _key(root)
    served = ContextVar("served_home", default=root_key)
    configs = {_key(root): hermes_config, _key(worker): FakeHermesConfig(), _key(other): FakeHermesConfig()}
    for home in (root, worker):
        configs[_key(home)].raw = {"plugins": {"enabled": ["workstreams"]}}

    constants = ModuleType("hermes_constants")
    constants.__dict__.update(get_hermes_home=lambda: Path(served.get()),
                              set_hermes_home_override=lambda home: served.set(_key(home)))
    monkeypatch.setitem(sys.modules, "hermes_constants", constants)
    module = sys.modules["hermes_cli.config"]
    monkeypatch.setattr(module, "load_config", lambda: configs[served.get()].load_config())
    monkeypatch.setattr(module, "save_config", lambda *a, **kw: configs[served.get()].save_config(*a, **kw))
    monkeypatch.setattr(module, "read_user_config_raw", lambda path=None: configs[
        _key(Path(path).parent) if path is not None else served.get()].read_user_config_raw())

    gateways = {_key(root): FakeGateway(), _key(worker): FakeGateway(), _key(other): FakeGateway()}
    gateways[_key(worker)].counter = 1000  # separate chat IDs, as in two profiles of one real gateway
    monkeypatch.setattr(runtime_mod, "Gateway", lambda home: gateways[_key(home)])
    settings: dict = {}

    def runtimes() -> tuple[Runtime, Runtime]:
        """A runtime per profile, as each copy of the plugin builds it; called again, a gateway restart."""
        made = []
        for home in (root, worker):
            rt = Runtime(home, settings=host_get_config(settings), start_thread=False)
            monkeypatch.setitem(runtime_mod._runtimes, _key(home), rt)
            made.append(rt)
        return made[0], made[1]

    coord, worker_rt = runtimes()
    project = tmp_path / "project"
    project.mkdir()
    return SimpleNamespace(root=root, worker=worker, other=other, configs=configs, gateways=gateways,
                           settings=settings, coord=coord, worker_rt=worker_rt, runtimes=runtimes, project=project,
                           served=served)


def _call(rt: Runtime, tool: str, sid: str = COORD, **args) -> dict:
    return json.loads(getattr(Tools(lambda: rt, lambda: ""), tool)(args, session_id=sid))


def _start(w, **args) -> dict:
    return _call(w.coord, "work_start", title=args.pop("title", "in worker"), instructions="Do it.",
                 cwd=str(args.pop("cwd", w.project)), **args)


def _made(gw: FakeGateway) -> list[str]:
    """The sessions ``gw``'s profile created for a workstream (a launch check's hidden chat isn't one)."""
    return [kw.get("title", "") for name, kw in gw.calls if name == "create_session" and not kw.get("hidden")]


def _links(home: Path) -> list[tuple[str, str]]:
    path = data_dir(home) / "workstreams.db"
    if not path.exists():
        return []
    with closing(sqlite3.connect(path)) as db:
        return db.execute("SELECT session_id, home FROM links ORDER BY session_id").fetchall()


def _rows(home: Path) -> int:
    path = data_dir(home) / "workstreams.db"
    if not path.exists():
        return 0
    with closing(sqlite3.connect(path)) as db:
        return db.execute("SELECT COUNT(*) FROM workstreams").fetchone()[0]


def _turn(hooks: Hooks, sid: str, report: str = "Done.\nSTATUS: done") -> None:
    hooks.pre_llm_call(session_id=sid)
    hooks.post_tool_call(session_id=sid, tool_name="terminal")
    hooks.post_llm_call(session_id=sid, assistant_response=report, user_message="go")
    hooks.on_session_end(session_id=sid, completed=True)


# -- where it starts -----------------------------------------------------------------------------------------

def test_a_workstream_started_in_another_profile_runs_there_and_its_row_stays_with_the_coordinator(world):
    out = _start(world, profile="worker")
    assert out["ok"], out
    assert out["started"]["profile"] == "worker"
    root_gw, worker_gw = world.gateways[_key(world.root)], world.gateways[_key(world.worker)]
    assert _made(worker_gw) == [""] and _made(root_gw) == []
    ws = world.coord.store.get("W1")
    assert worker_gw.titles[ws.session_id] == "[default] W1 · in worker"
    assert ws.home == _key(world.worker)
    # The brief went to worker's session, after the link that lets worker's hooks find this registry.
    [brief] = [kw for name, kw in worker_gw.calls if name == "submit"]
    assert brief["session_id"] == ws.session_id and "Do it." in brief["text"]
    assert _links(world.worker) == [(ws.session_id, _key(world.root))]
    assert _rows(world.worker) == 0  # the coordinator's registry is the only one with its row
    # The gateway judged the launch in worker, and left no chat of its own there.
    assert [kw.get("hidden") for name, kw in worker_gw.calls if name == "create_session"] == [True, None]
    assert not [name for name, _ in root_gw.calls]

    plain = _start(world, title="here")
    assert plain["ok"] and "profile" not in plain["started"]
    assert world.coord.store.get("W2").home == "" and _made(root_gw) == ["W2 · here"]


def _renames(gw: FakeGateway) -> list[tuple[str, str]]:
    return [(kw["session_id"], kw["payload"]["title"]) for name, kw in gw.calls
            if name == "mutate" and kw.get("operation") == "rename"]


def test_a_long_title_still_names_the_chat_cut_to_hermess_limit(world):
    long = "x" * 87  # 102 characters with "[default] W1 · ", past Hermes's 100, as the titles of the issue were
    out = _start(world, profile="worker", title=long)
    assert out["ok"], out
    assert not [n for n in out["notes"] if "untitled" in n], out["notes"]
    worker_gw, ws = world.gateways[_key(world.worker)], world.coord.store.get("W1")
    cut = "[default] W1 · " + "x" * 84 + "…"
    assert len(cut) == HERMES_TITLE_MAX
    assert _renames(worker_gw) == [(ws.session_id, cut)]  # the chat session.create gave this workstream
    assert worker_gw.titles[ws.session_id] == cut
    assert ws.title == long  # the registry keeps the whole title


def test_a_long_title_still_starts_the_workstream_in_the_coordinators_profile(world):
    out = _start(world, title="y" * 120)  # the longest title work_start keeps, given to session.create
    assert out["ok"], out
    [made] = _made(world.gateways[_key(world.root)])
    assert made == "W1 · " + "y" * 94 + "…" and len(made) == HERMES_TITLE_MAX


def test_a_rename_the_gateway_refuses_for_another_reason_still_says_the_chat_is_untitled(world):
    world.gateways[_key(world.worker)].errors["mutate"] = GatewayError("session.mutate: storage_unavailable", code=5001)
    out = _start(world, profile="worker")
    assert out["ok"], out
    assert any(n.startswith("its chat is untitled (session.mutate: storage_unavailable)") for n in out["notes"])


def test_the_profile_setting_picks_the_profile_and_an_empty_argument_keeps_the_coordinators(world):
    world.settings["profile"] = "worker"
    assert _start(world, title="by setting")["started"]["profile"] == "worker"
    kept = _start(world, title="kept here", profile="")
    assert kept["ok"] and "profile" not in kept["started"]
    assert world.coord.store.get("W2").home == ""
    world.settings["profile"] = "default"  # the coordinator's own profile, named
    assert "profile" not in _start(world, title="named default")["started"]


@pytest.mark.parametrize("case", ["missing", "bad-name", "plugin-off", "unserved", "setting-unreadable"])
def test_a_profile_it_cant_run_in_is_refused_before_anything_exists(world, case):
    profile = "worker"
    if case == "missing":
        profile = "nope"
    elif case == "bad-name":
        profile = "../worker"
    elif case == "plugin-off":
        world.configs[_key(world.worker)].raw = {"plugins": {"enabled": ["other"]}}
    elif case == "unserved":
        world.gateways[_key(world.worker)].errors["create_session"] = GatewayError(
            "no gateway to attach to (state='inaccessible', reason='profile_mismatch')")
    if case == "setting-unreadable":
        def broken(key, default=None):
            if key == "profile":
                raise OSError("config.yaml unreadable")
            return default
        world.coord._settings = broken
        out = _start(world)
    else:
        out = _start(world, profile=profile)
    assert not out["ok"]
    expected = {"missing": "no Hermes profile 'nope'", "bad-name": "profile must be a Hermes profile name",
                "plugin-off": "plugin isn't enabled in profile 'worker'",
                "unserved": "couldn't start the workstream in profile 'worker': no gateway to attach to",
                "setting-unreadable": "the setting profile couldn't be read"}[case]
    assert expected in out["error"], out
    # Never a start in the coordinator's profile instead, and nothing made anywhere.
    assert world.coord.store.get("W1") is None and _rows(world.root) == 0
    assert all(_made(gw) == [] for gw in world.gateways.values())
    assert _links(world.worker) == [] and not (world.root / "profiles" / "nope").exists()


# -- what the coordinator hears --------------------------------------------------------------------------------

def test_the_hooks_of_the_other_profile_report_the_turn_to_the_coordinator(world):
    ws = world.coord.store.get(_start(world, profile="worker")["started"]["ref"])
    root_gw = world.gateways[_key(world.root)]
    root_gw.sessions[COORD] = {"running": False}
    worker_hooks = Hooks(lambda: world.worker_rt)  # worker's copy of the plugin
    _turn(worker_hooks, ws.session_id)

    ended = world.coord.store.get(ws.ref)
    assert (ended.turns, ended.status, ended.reported_status, ended.tool_calls) == (1, "idle", "done", 1)
    assert world.coord.deliver_due(now=time.time() + 60) == 1
    [update] = [kw for name, kw in root_gw.calls if name == "submit"]
    assert update["session_id"] == COORD and f"{ws.ref} 'in worker' finished a turn" in update["text"]
    assert _rows(world.worker) == 0

    worker_hooks.pre_llm_call(session_id=ws.session_id)
    worker_hooks.on_human_input_request(session_id=ws.session_id, kind="approval", prompt="rm -rf build?",
                                       request_id="r1")
    assert world.coord.store.get(ws.ref).status == "waiting"
    assert [i.kind for i in world.coord.store.due(time.time() + 60)] == ["waiting"]


def test_a_compaction_and_a_gateway_restart_keep_the_workstream_bound_to_its_coordinator(world):
    ws = world.coord.store.get(_start(world, profile="worker")["started"]["ref"])
    Hooks(lambda: world.worker_rt).post_compaction(session_id="compacted-1", old_session_id=ws.session_id)
    coord, worker_rt = world.runtimes()  # a restart: new runtimes on the same files, nothing kept in memory
    worker_hooks = Hooks(lambda: worker_rt)
    _turn(worker_hooks, "compacted-1")
    after = coord.store.get(ws.ref)
    assert after.session_id == ws.session_id and after.turns == 1 and after.status == "idle"
    assert coord.store.resolve("compacted-1") == "compacted-1"  # the alias lives in worker's registry only
    assert worker_rt.store.resolve("compacted-1") == ws.session_id

    worker_gw = world.gateways[_key(world.worker)]
    sent = _call(coord, "work_send", ref=ws.ref, text="more")
    assert sent["ok"] and sent["outcome"] == "started"
    assert [kw["session_id"] for name, kw in worker_gw.calls if name == "submit"][-1] == ws.session_id


def test_the_workstream_is_a_workstream_in_its_own_profile_too(world):
    ws = world.coord.store.get(_start(world, profile="worker")["started"]["ref"])
    _start(world, title="sibling")
    Hooks(lambda: world.worker_rt).post_compaction(session_id="compacted-1", old_session_id=ws.session_id)
    for sid in (ws.session_id, "compacted-1"):
        nested = _call(world.worker_rt, "work_start", sid, title="nested", instructions="x", cwd=str(world.project))
        assert not nested["ok"] and "can't start workstreams" in nested["error"]
        assert [w["ref"] for w in _call(world.worker_rt, "work_list", sid)["workstreams"]] == ["W2", "W1"]
        steer = _call(world.worker_rt, "work_send", sid, ref="W2", text="x")
        assert not steer["ok"] and "can't steer" in steer["error"]
    assert world.coord.store.get("W3") is None and _rows(world.worker) == 0


def test_the_coordinators_calls_reach_the_session_in_its_profile(world):
    ws = world.coord.store.get(_start(world, profile="worker")["started"]["ref"])
    root_gw, worker_gw = world.gateways[_key(world.root)], world.gateways[_key(world.worker)]
    read = _call(world.coord, "work_read", ref=ws.ref, transcript=True)
    assert read["ok"] and read["workstream"]["last_messages"] and read["workstream"]["profile"] == "worker"
    worker_gw.sessions[ws.session_id]["running"] = True
    assert _call(world.coord, "work_send", ref=ws.ref, text="steer it")["outcome"] == "steered"
    assert _call(world.coord, "work_stop", ref=ws.ref)["outcome"] == "stopped"
    worker_gw.sessions[ws.session_id]["running"] = False
    closed = _call(world.coord, "work_close", ref=ws.ref, archive=True)
    assert closed["ok"] and "chat archived" in closed["notes"]
    names = {name for name, kw in worker_gw.calls if kw.get("session_id") == ws.session_id}
    assert {"transcript", "correct", "interrupt", "mutate"} <= names
    assert not [kw for name, kw in root_gw.calls if kw.get("session_id") == ws.session_id]


def test_a_link_the_coordinators_registry_doesnt_confirm_grants_no_access(world):
    ws = world.coord.store.get(_start(world, profile="worker")["started"]["ref"])
    assert _links(world.worker) == [(ws.session_id, _key(world.root))]
    world.worker_rt.store.link("stray", _key(world.root))         # no row there on this session
    world.worker_rt.store.link("elsewhere", _key(world.other))     # a profile without a registry
    world.worker_rt.store.link("outside", str(world.root.parent))  # not a profile of this root
    hooks = Hooks(lambda: world.worker_rt)
    for sid in ("stray", "elsewhere", "outside"):
        _turn(hooks, sid)
        nested = _call(world.worker_rt, "work_start", sid, title=f"from {sid}", instructions="x",
                       cwd=str(world.project))
        assert not nested["ok"] and "confirm" in nested["error"]
    assert world.coord.store.get(ws.ref).turns == 0
    assert not (data_dir(world.other) / "workstreams.db").exists()
    assert not (data_dir(world.root.parent)).exists()
    assert {w.ref for w in world.coord.store.all_open()} == {ws.ref}


# -- its worktree's trust lives in the config of the profile it runs in -----------------------------------------

def _git(cwd: Path, *args: str) -> str:
    return subprocess.run(["git", "-C", str(cwd), "-c", "user.email=t@t", "-c", "user.name=t", *args],
                          capture_output=True, text=True, check=True).stdout.strip()


@pytest.fixture()
def repo(tmp_path: Path) -> Path:
    origin, repo = tmp_path / "origin.git", tmp_path / "repo"
    _git(tmp_path, "init", "-q", "--bare", "-b", "main", str(origin))
    _git(tmp_path, "init", "-q", "-b", "main", str(repo))
    (repo / ".agents" / "skills" / "x").mkdir(parents=True)
    (repo / ".agents" / "skills" / "x" / "SKILL.md").write_text("---\nname: x\ndescription: x\n---\nx\n")
    _git(repo, "add", ".")
    _git(repo, "commit", "-q", "-m", "init")
    _git(repo, "remote", "add", "origin", str(origin))
    _git(repo, "push", "-q", "-u", "origin", "main")
    _git(repo, "remote", "set-head", "origin", "main")
    return repo.resolve()


@contextmanager
def _served(world, home: Path):
    token = world.served.set(_key(home))
    try:
        yield
    finally:
        world.served.reset(token)


def test_its_worktree_is_trusted_in_the_config_of_the_profile_it_runs_in(world, repo):
    root_cfg, worker_cfg = world.configs[_key(world.root)], world.configs[_key(world.worker)]
    worker_cfg.raw = {**worker_cfg.raw, "skills": {"trusted_project_dirs": [str(repo)]}}
    before = json.dumps(root_cfg.raw)
    with _served(world, world.root):  # the coordinator's tool runs in the root's context
        out = _start(world, profile="worker", cwd=repo, worktree=True)
    assert out["ok"], out
    wt = world.coord.store.get("W1").worktree
    assert worker_cfg.trusted() == [str(repo), f"{wt}/."]
    assert json.dumps(root_cfg.raw) == before
    assert any("is in skills.trusted_project_dirs" in n for n in out["notes"])

    # Merged and closed a day later: work_cleanup takes the entry off worker's list again.
    (Path(wt) / "x.txt").write_text("x\n")
    _git(Path(wt), "add", "x.txt")
    _git(Path(wt), "commit", "-q", "-m", "x")
    _git(repo, "merge", "-q", "--no-ff", "-m", "merge", world.coord.store.get("W1").branch)
    _git(repo, "push", "-q", "origin", "main")
    store = world.coord.store
    store.note_turn_start(store.get("W1").session_id, now=time.time() - 25 * 3600 - 60)
    store.note_turn_end("W1", now=time.time() - 25 * 3600)
    store.update("W1", status="idle", expect_turn=0)
    with _served(world, world.root):
        assert _call(world.coord, "work_close", ref="W1")["ok"]
        [item] = _call(world.coord, "work_cleanup", ref="W1", confirm=True)["workstreams"]
    assert item["action"] == "removed" and item["trust"] == "untrusted", item
    assert worker_cfg.trusted() == [str(repo)] and json.dumps(root_cfg.raw) == before
