# AGENTS.md — hermes-workstreams

Hermes plugin (Python) in which a chat starts, steers and hears back from persistent Hermes sessions
("workstreams"). User-facing docs are in pt-BR (`README.md`, `CONTRIBUTING.md`, `SECURITY.md`);
code, comments and commit messages are in English.

## Layout

- `workstreams/` is the plugin itself (what Hermes loads as a package; install path
  `Electivus/hermes-workstreams/workstreams`): `plugin.yaml`, `__init__.py` (`register(ctx)`),
  `tools.py` (coordinator tools), `hooks.py` (lifecycle hooks), `runtime.py` (per-profile registry
  + delivery thread), `store.py` (SQLite registry), `gateway_client.py` (`hermes-gateway-v1` socket
  client), `texts.py` (brief/update/digest texts), `gitops.py`, `threads.py` (the one way to start a thread).
- `tests/` runs offline with a fake gateway (`conftest.py` loads `workstreams/` as the package
  `hermes_workstreams`, and fakes `gh`); cleanup tests use real git in temp repos with a bare local
  `origin`. `scripts/live_*.py` run against the real gateway and cost model calls.
- `scripts/apply_repo_policy.py` applies `.github/repository-policy.json` (settings, Actions policy,
  rulesets, Dependabot) with `gh`. `scripts/check_version.py` is the version check CI runs.
- `docs/` holds `README.md` (a summary of the study the design came from and of the facts checked live) and
  `abrir-publico.md` (the runbook for opening the repository to the public).

## Rules

- Use only documented Hermes surfaces: the `ctx` plugin API, the published plugin modules
  (`hermes_constants`, ...), and the `hermes-gateway-v1` wire (`hermes gateway attach --json` +
  canonical session methods). Never import `tui_gateway.server` or other core internals, never patch
  core objects. `hermes plugins validate workstreams` must pass (it runs the no-core-override check).
- Runtime state lives in `<hermes home>/plugin-data/workstreams/`, never in the plugin folder.
  Resolve the home per call (`get_hermes_home()` follows the profile being served).
- Start a thread only with `threads.start(name, target, profile=...)`: a home for a thread that outlives whoever
  starts it (delivery), `threads.CALLER` for work done on the caller's behalf (the trust step), `threads.LAUNCHER`
  for one that must see the launching home (boot). A plain `threading.Thread` sees the launching profile, not the
  served one.
- Hooks never block on the network or on Hermes's config: write the registry, then wake the delivery
  thread, and read settings only through `Runtime.hook_setting`. Every hook catches its own exceptions.
- A broad `except Exception` or `except BaseException` that ruff flags carries `# noqa: BLE001 - <why>`. Ruff (`BLE`
  and `RUF100`) fails on a broad handler without the marker and on a `noqa` that suppresses nothing; the reason is a
  convention, ruff does not check it. A handler that logs with `exc_info=True` or re-raises takes no marker.
- Boot delivery (`runtime.deliver_after_boot`): `register` itself only checks that the profile's registry
  file exists, never opens SQLite. A short thread reads the registry: nothing pending ends it, a failed read (a busy
  registry) is read again. With updates pending it starts the delivery thread only once this process is the gateway
  (holds the runtime lock and is the pid `read_runtime_status` names; the lock alone holds in a fork too) and the
  control socket's `resolve-profile` answers `attachable` for the profile (`gateway_client.ready`; the lock, and a
  `running` runtime status, come before the gateway serves). `resolve-profile` is published wire, one of the three
  public verbs in gateway-internals.md "Local control socket", spoken over the socket by the plugin itself, not an
  import (`gateway.control_socket` is not in the plugin API); it mints no ticket, opens no WebSocket and counts as no
  client. `ready` skips the contract's owner and mode checks: it is only a hint, and delivery's `attach` makes them.
  Never probe readiness with a gateway connection: each costs a ticket. A probe that says "not yet" costs no
  delivery attempt. Once the thread starts the Runtime, boot delivery is a delivery like any other: each failure,
  also an `attach` that refuses what `resolve-profile` called attachable, counts one attempt and waits the normal
  backoff (accepted limit, decided by the owner; no grace window: one needs repeated `attach` calls, and each leaves
  a 30 s ticket that holds a pending restart). `ready` waits up to 5 s per candidate per call (not a total deadline)
  and speaks only `AF_UNIX`. It starts no new read or check after `BOOT_WAIT_S`; one under way may end later.
  `shutdown_all` sets its stop flag under `_lock`, whatever order Hermes runs the unload callbacks in (last
  registered first): after an unload it starts no delivery. A profile without a registry gets no file, thread or
  gateway connection. Elsewhere, delivery starts with the first hook.
- `gateway_client.attach` passes `-p default` for a home whose parent folder is not `profiles` (Hermes's own test
  for a profile `HERMES_HOME`): without a flag Hermes follows the root's sticky `active_profile`.
- Every `prompt.submit` carries a `submission_id`; a retry of the same delivery reuses it, so the
  gateway admits it once.
- A tool names work by ref (`W1`), never by session id, and only reaches its own chat's work.
  Workstreams may read siblings but never start, steer, stop, close or clean up work.
- Text from a workstream reaches the coordinator labelled as data, never as the user's go-ahead.
- `work_close` deletes nothing. Only `work_cleanup` removes, and only a closed, idle workstream's
  own clean worktree under `<repo>/.worktrees/` and its `ws/...` branch, once merged and
  `cleanup_after_hours` after its last turn: `git worktree remove` without `--force`, the branch
  deleted only at the commit the checks saw. The self-learning review reads the repo after a turn.
- Read the gateway's wire shapes from its contracts (`tui_gateway/contracts/*.py`) before using a
  field: `session.steer` acks `queued`, `session.transcript` tool rows carry no `text`, and only
  `session.resume` carries a session's `running`.
- No runtime dependencies beyond the standard library and what Hermes ships (`websockets`). `gh` is
  optional: without it, `work_cleanup` falls back to git.
- A change to `workstreams/` raises the version in `workstreams/plugin.yaml`, `tools.VERSION` and `pyproject.toml`,
  all three together and above the version `main` has when the PR merges, not only above the one the branch left.
- A turn's progress counts only the tool calls between its start and its end. What the session does
  afterwards (Hermes's memory and skill review runs as a fork with the same session id) only moves
  `last_activity_at`: it changes no state and wakes no coordinator. `work_cleanup` waits from the later
  of the turn's end and that activity, never from before the turn's end.
- A text says a worktree is there only after checking the folder and `git worktree list`
  (`tools._worktree_state`). Hooks don't check: they run no subprocess.
- No tool, hook or command deletes registry rows. `Store.purge` is for the `scripts/live_*.py` runs to
  remove the rows of the coordinator chat they created; it deletes only a ref that coordinator owns. A
  ref is never reused.
- `expect_turn` is the report a workstream owes its coordinator: `work_start` and `work_send` set it,
  only a turn that finishes normally clears it. An interrupted or failed turn and `work_stop` carry it.
  A turn that finishes normally with `STATUS: in-progress` is a pause to wait on the workstream's own
  subagent or process: it leaves `expect_turn` as it was, wakes nobody, and shows in the digest.
- The plugin never starts a turn in a paused workstream on its own: a turn there starts from the user's message in
  its chat, from `work_send`, or from Hermes when returned work arrives. From NousResearch/hermes-agent@97bc2a734f on,
  Hermes runs the workstream's returned work (an async delegation's final result, a `notify_on_complete` exit) as
  its next turn, once, with nobody watching, also after a `work_close` or a `work_stop`, except (read in Hermes's
  code, not run on a gateway) in a chat the user closed and, with nobody watching, for a failed delegation result
  that follows three in a row: those stay notes. A gateway restart while that background process runs leaves no
  turn and no note; a delegation running at the restart comes back as a partial result and gets its turn.
  On an older Hermes the result stays a note and no turn starts.
- A session is known by the id it had before any compaction. `post_compaction` only inserts an alias (`aliases`: new
  id -> previous id, never updated or deleted) in the registry of the profile it fires in, and renames no row. Every
  lookup by an id Hermes hands the plugin goes through `Store.resolve`, which follows the aliases back; the plugin
  also addresses the gateway by that first id, since a later segment's id is refused. The hook keeps the alias
  in the process (`store.remember_alias`, per registry file) before anything touches the registry: building a
  `Runtime` opens nothing (`Runtime.store` opens on first use). Then it tries to write it. After a write that
  fails, the next `resolve` in the same process tries again without waiting on a locked registry, and the next
  compaction hook there tries again but waits on the lock (`Runtime.add_alias` calls `Store.save_aliases` with its
  default wait); no other registry access tries, and a restart before a write lands loses it. At each step `resolve`
  takes the registry's link over one in memory (insert only: the first link wins in both). A loop ends at the one
  id of it a `workstreams` row names (the session's first id, the only one the gateway takes `prompt.submit` on);
  with none or several, `resolve` raises `store.Undecided`.
- A read that fails in a decision of identity or permission is never a default ("no alias", "not a workstream", "not
  a coordinator", the default of `max_running` or `cleanup_after_hours`): `resolve`, `by_session`, `is_coordinator`
  and `_ref_of` raise `store.Undecided`, and so does `Runtime.setting(..., strict=True)`, which those two settings
  and `profile` use. What a session runs on is no such decision: a failed read of `reasoning` leaves it to the
  profile. The plugin reads no `model` or `provider` setting: Hermes's `get_config` refuses the key `model` on
  every read (a reserved root), and a `provider` alone would change the profile's route or model behind it; a
  session's model and provider come from `work_start`'s arguments or from the profile it runs in. A
  tool makes these reads before it changes anything and refuses with the reason (`tools._refusing`), `/workstreams`
  says so, a hook logs it and changes nothing. A read that only words a reply never becomes a refusal after an
  effect: the `cleanup_after_hours` in `work_close`'s note falls back to neutral text. Other failures can still come
  after an effect, and the reply names it: `work_start` leaves a `failed` row when git refuses the worktree, and
  `work_send` recreates a removed worktree before it learns the chat is gone. Memory never answers for a registry
  it can't read.
- A review holds its author's PR still. `work_start` with `reviews=<ref>` (a workstream of the same chat)
  starts only once that author finished (`STATUS: done` or a failed turn; `tools._unfinished`) and creates nothing
  when it refuses. From its start the review holds the author (`Workstream.holds_review`, the one predicate
  `Store.reviewing` and `work_list` use) until a turn of the review ends `STATUS: done` or fails, `work_stop` stops
  it, or it is closed. A turn that ends `needs-input` or `in-progress` is no verdict. Only `work_stop` releases by
  stopping: it writes `stopped_at`, and the hold drops while `status` is `interrupted` with `stopped_at` not before
  the last turn's start. An `interrupted` the hooks write (the user stopping the review's turn in its chat) releases
  nothing, and a turn after the stop holds again. While held, `work_send` to the author refuses unless the author is
  `waiting` on the user, and `work_send` to a review the registry has inactive (closed, or a status other than
  `starting`, `running` or `waiting`) refuses while its author hasn't finished. The check reads the registry, not the
  gateway: a review whose turn the gateway lost, still `running` in the registry, gets the text queued.
  Without `reviews`, nothing is held.
- The compaction link is data Hermes hands a hook once, so it never depends on the registry opening at that moment.
  The turn hooks still lose their event to a registry locked past the busy timeout. A tool decides a refusal
  that needs no registry (no session, a delegated subagent) before it asks for the runtime.
- `work_read` builds each reply from one registry read (`Store.get_with_report`, a single statement), so its
  `status`, `turns`, texts and `text_version` describe one instant. `text_version` hashes the stored `report` and
  `latest_reply`; a read whose `text_version` differs from the workstream's current one refuses with `text_changed`,
  without a page or a new token.
- One deliverer per registry: the delivery is a lease in the registry (`lease` table, `Store.take_lease`), and
  only the runtime holding it sends. The holder renews it before each step it may block on, for as long as that step
  may last (`IDLE_LEASE_S` between passes, renewed by the delivery thread's idle wait only while no pass of that
  runtime runs; `STEP_LEASE_S` before each step of a pass). Stopping the runtime releases it; a holder stuck past its
  step, or dead, loses it when it runs out, and the next takes over. No descriptor holds it, so nothing a child
  inherits keeps it. `deliver_due` without it sends nothing and returns 0. Hooks and tools in other processes only
  write the outbox, and the holder sees those rows through `PRAGMA data_version` within `OWNER_POLL_S`. Taking the
  lease bumps its fence: pinning, postponing, counting and dropping take the fence (`fence=`, required) and land only
  while that holding lasts (`store.LeaseLost` otherwise, which ends the pass); the gateway's confirmation
  (`mark_delivered`) takes none and lands from anyone. Holding it gives no right to stall: what raises in the gateway
  counts as a failed attempt and the pass goes on to the next batch; what the registry or its send gate raises
  before the send (`sqlite3.Error`) defers the batch with no attempt spent; the confirmation is written before the
  socket closes, and one the registry can't record is kept in the process (`Runtime._admitted`) and recorded by the
  next pass, never counted and never sent again from there. Every gateway call ends within its timeout, its sends
  included (`Connection._send` shuts the socket down at the deadline: only a receive takes a timeout of its own), and
  leaving a connection ends within `CLOSE_TIMEOUT_S` (`Gateway.connection` does the same around `close()`, whose own
  timeout starts only once websockets' reader lets go of the connection's lock). A runtime delivers only in the
  process that built it (`Runtime._pid`). An outbox row is pending, delivered or dropped, never two: every write is a
  compare-and-set on `delivered_at IS NULL AND dropped_at IS NULL`, except a confirmation, which wins and clears
  `dropped_at`. The `outbox_one_end` trigger repairs, never refuses, the row an older writer leaves with both marks.
- `on_session_end` with `interrupted` is an interruption only while a turn is running or expected: Hermes
  sends the same call when it tears down an idle session, and then nothing in the registry changes.
- `work_start` checks `reasoning` and `skills` before it writes anything. A workstream's session is
  created with the model, provider, reasoning and skills on its registry row (`launch` table), and
  `session.create` freezes reasoning and skills in the session: no later path sends them again.
- `trust.py` (a stand-in for NousResearch/hermes-agent#99566): `work_start` and the recreation in `work_send`
  add the path of a worktree the plugin created to `skills.trusted_project_dirs` before the session hears
  anything. The decision comes from the list read the write is built on, taken after every wait the plugin
  controls: the primary checkout (`gitops.main_checkout`, from the common `.git` when the start runs, never the
  worktree a start runs in) listed, the worktree path resolving to `<primary>/.worktrees/<name>`, no entry
  naming it yet. After the write the list is read again, and the entry comes off if either of the first two no
  longer holds. That path is the only identity checked: a folder or `.git` file swapped in at it gets the trust.
  The swap needs write access inside the trusted primary checkout, which already lets anyone put skills in its
  own `.hermes/skills`, so it grants nothing new; docs say no more than that. The plugin's entry is
  `trust.own_entry` (`<resolved primary>/.worktrees/<name>/.`, never taken from where the path points), a
  spelling neither Hermes nor `hermes skills trust` writes, so that string in the list is the proof the plugin
  wrote it. The `trust` table records the string before the save (`pending`); its later state only feeds
  reports, never a removal. A start that finds its own entry listed keeps it, or takes it off when the decision
  says no. Removal takes off every exact copy of that string, for a workstream whose record names it:
  `work_cleanup` with `confirm` after removing the worktree or once a closed workstream's folder is gone, and a
  start that fails after the write. Every other entry naming the worktree stays; for a workstream with a `trust`
  row (its start got as far as the decision) the item's `trust_note` names it. The whole step runs in a worker,
  in a copy of the caller's context so that it reads and saves the served profile's config, and the tool waits
  on it for at most `trust.TIMEOUT_S`, Hermes's config lock included; a save already under way may land later,
  and the worker records it by the same rule. The entry does not follow changes after that re-read. Every list
  change goes through `trust.py`, and a trust failure is a note, never a failed start.
  `tests/test_trust_schedules.py` enumerates the interleavings; a protocol change keeps it passing.
- `work_start` removes no worktree and no branch, also when it fails. With `worktree=true` the gateway
  judges the launch options before the worktree exists (`tools._check_launch`: a hidden, untitled chat,
  deleted at once), so a refused start creates nothing.

## Repeated mistakes and what stops them

Each row is a mistake made twice in real work, with both occurrences, and what fails when the rule is broken. "Review
only" means nothing fails: a reviewer has to catch it. A row needs two occurrences; when a mistake in this table
happens again, move its rule up to the highest level that works (structure, a check, a test, docs last).

| Rule | Made twice | Enforced by | Where it doesn't hold |
|---|---|---|---|
| A PR that changes `workstreams/` raises the version above the one `main` has when it merges. | Three PRs merged as 0.2.11, the last two after the first had already taken that number: three builds, one number. Later two PRs met at 0.2.14, and one was renumbered by hand. | `scripts/check_version.py --base HEAD^1`, a step of the `CI` job on every pull request and push to `main`. The "Protect default branch" ruleset takes changes to `main` only by PR, needs `CI` green on an up-to-date branch and has no bypass actors. | Skipped on `workflow_dispatch`; locally only when someone runs it (`--base origin/main`). It reads `plugin.yaml` only (`test_versions_agree` checks the other two) and never the schema number. Any change to `workstreams/` needs a new version, a comment included. |
| A plugin thread starts through `threads.start(name, target, profile=...)`, which names the profile it runs for. | The delivery thread read the launching profile's settings from 0.1.0 until 0.2.5. The trust worker read and saved the launching profile's `config.yaml` while the PR that added it (0.2.4) was in review, until its fourth round. | Ruff's TID251 refuses `threading.Thread` in `workstreams/` and names the helper (`ruff check .`, the `CI` job's Lint step). `tests/test_threads.py` checks the three modes and runs ruff on the lines that shipped. | `tests/` and `scripts/` are exempt. `threading.Timer`, `concurrent.futures`, `_thread` and `run_in_executor` aren't refused. Which mode a thread needs is review. |
| A text says only what the code does: `README.md`, `SECURITY.md`, `CONTRIBUTING.md`, this file, the texts in `texts.py`, docstrings and comments. | README: the digest hook "doesn't read the disk". The brief: a returned result always starts the next turn. A comment: the `wakes_per_hour` hold spends no attempt. README: a `model` setting Hermes never lets the plugin read. | Review only (P2 below). | Everywhere: nothing fails. |

## Test

```sh
uv venv .venv && uv pip install --python .venv/bin/python --require-hashes -r requirements-dev.txt
.venv/bin/python -m ruff check . && .venv/bin/python -m pytest
.venv/bin/python scripts/check_version.py --base origin/main
hermes plugins validate workstreams
# live, costs model calls; run with the Python that runs Hermes, from a checkout, on a profile kept for tests;
# --clean deletes the chats and registry rows of an interrupted run (the folder it printed as `run folder:`):
HERMES_HOME=<test profile home> <hermes venv>/bin/python scripts/live_smoke.py --dir ~/.hermes/cache/scratch/ws-live --cleanup
HERMES_HOME=<test profile home> <hermes venv>/bin/python scripts/live_smoke.py --clean <run folder>
# no model calls: a scratch home and its own gateway (HERMES_GATEWAY_LOCK_DIR), the real one untouched:
<hermes venv>/bin/python scripts/live_trust.py --dir ~/.hermes/cache/scratch/ws-trust
# no model calls: an update left pending across a restart of a scratch multiplexed gateway goes out:
<hermes venv>/bin/python scripts/live_boot_delivery.py --dir ~/.hermes/cache/scratch/ws-boot
# no model calls: a rotating compaction of the workstream and of the coordinator keeps both themselves:
<hermes venv>/bin/python scripts/live_compaction.py --dir ~/.hermes/cache/scratch/ws-compaction
```

## Changes and install

Changes reach `main` only through a PR with the `CI` check green and every review thread resolved
(`CONTRIBUTING.md`). The installed plugin is a Hermes-managed clone of this repo
(`hermes plugins install Electivus/hermes-workstreams/workstreams`); after a merge run
`hermes plugins update workstreams`, then `hermes plugins disable workstreams && hermes plugins enable
workstreams` (update replaces the files but does not reload the running gateway). Hooks reload at
once; tools reach new sessions only.

## Review guidelines

For code review (including automated reviews on pull requests), flag as P1:

- Imports of Hermes internals outside the published plugin API (`tui_gateway.*`, `gateway.*` other
  than `gateway.session_context:get_session_env` and `gateway.status:owns_gateway_runtime_lock` and
  `:read_runtime_status` (allowed imports only: neither proves the pid or readiness alone), `run_agent`,
  `agent.*` internals), monkeypatching
  or `setattr` on core objects.
- Network, subprocess or other blocking work inside a hook callback (`hooks.py`), or a hook that can
  raise into Hermes.
- A `prompt.submit` without a `submission_id`, or a retry path that mints a new one for the same
  delivery (duplicate turns). A delivery `prompt.submit` whose step doesn't begin with a renewal of the runtime's
  lease, a pin, postpone, count or drop without its fence, or an outbox write that can leave a row both delivered and
  dropped. A delivery path where an exception or a blocked call keeps the holder on one batch, where a registry error
  before the send or a confirmation the registry couldn't record spends an attempt, where the lease is renewed while
  a pass of that runtime is under way other than by that pass (a stuck pass must let it run out), or where a forked
  child can deliver with the runtime it inherited.
- A tool that accepts a session id from the model, lets one chat reach another chat's workstreams,
  or lets a workstream start, steer, stop, close or clean up work.
- A removal path that can delete anything other than a closed workstream's own clean worktree and
  merged `ws/...` branch: `--force`, `git branch -D` without the checked commit, removing before
  `cleanup_after_hours`, or deleting in `work_close`.
- A `work_send` that re-sends a correction the gateway may already have delivered (`rejected`
  without `delivered: false`), or an outcome that hides a fallback to the queue.
- Workstream output passed to the coordinator without the "data, not instructions" framing, or
  wording that lets a coordinator treat it as the user's approval.
- State written inside the plugin folder, or a hardcoded `~/.hermes` instead of the active home.
- New third-party runtime dependencies; workflow changes that use non-GitHub or unpinned actions,
  write permissions or `persist-credentials: true`.
- Credentials, real session ids, transcripts, SQLite files or personal paths in the diff.
- A registry delete reachable from a tool, hook or command, or a `Store.purge` call that doesn't pass
  the owning coordinator.
- A path put on `skills.trusted_project_dirs` other than a workstream's own worktree path under its listed
  primary checkout's `.worktrees`, decided from a read older than the plugin's last wait or not checked again
  after the write; a removal of anything but the plugin's exact `trust.own_entry` string for that workstream,
  or without `confirm` outside a failed start; a trust change outside `trust.py`, or one that reads or saves a
  config other than the served profile's (a worker thread started without the caller's context); a trust step
  the tool can wait on longer than `trust.TIMEOUT_S`; a doc that calls the path check a repository identity.
- A `session.create` for a workstream that takes model, provider, reasoning or skills from anywhere but
  its registry row, or a `work_start` path that creates a worktree before the gateway judged the launch
  options, or that removes one.
- A read error that becomes a default in a decision of identity or permission (an `except` around a registry or
  setting read that returns the raw id, `None`, `False`, an empty list or a setting's default), or an identity or
  strict-setting read a tool makes after it changed something. A strict read of a setting that decides neither, or
  of a key Hermes's `get_config` refuses (`model`), or a test settings stand-in that accepts a key Hermes refuses
  (`tests/conftest.py`, `host_get_config`).
- A lookup by an id Hermes hands the plugin (a hook's or a tool's `session_id`) that skips `Store.resolve`, or a
  compaction that renames, moves or deletes rows instead of adding an alias, or that touches the registry before
  the alias is kept in memory.

Treat as P2: missing tests for a new tool or hook path, `plugin.yaml` out of sync with `register()`,
a version bump missing in one of the three places, a text that says more than the code does (`README.md`,
`SECURITY.md`, `CONTRIBUTING.md`, this file, the texts in `texts.py`, docstrings and comments).
