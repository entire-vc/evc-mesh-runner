"""The runner loop: several sessions per agent, bounded by the agent's own cap.

Every tick, for each agent:
  1. heartbeat the Mesh checkouts of running attempts (first, so nothing below
     can starve them);
  2. settle finished turns (outcome → waiting / ready / completed / failed),
     enforcing the turn time limit and the grace for leftover child processes;
  3. check wake conditions of waiting attempts;
  4. while active attempts < cap: resume ready attempts, then start new tasks;
  5. now and then, return held worktrees that became safe.

Each attempt is processed in its own error boundary: one bad task, one broken
response or one network blip affects that attempt only. A single runner owns a
state directory (file lock), and every state change is conditional on the
state it was decided from.
"""
from __future__ import annotations

import collections
from copy import copy
from functools import partial
import datetime as dt
import fcntl
import json
import logging
import math
import os
import sqlite3
import subprocess
import threading
import time
import types
from collections.abc import Mapping
from http.client import HTTPException
from pathlib import Path

from . import (
    answer_desk,
    auth,
    checkout_fence,
    config_reload,
    delivery_recovery,
    delivery_requests,
    effort_policy,
    first_start,
    harness_hold,
    interactive,
    lane_admission,
    lane_transfer,
    lane_writer_lock,
    launch_guard,
    launch_probe,
    lifecycle,
    local_canon,
    maintenance,
    marks,
    mention_replay,
    merge_job,
    native_result_config,
    native_result_rebind,
    op_pause,
    operator_alert,
    prechange_handoff,
    prestart_hold,
    progress,
    queue_cleanup,
    queue_order,
    queue_wait,
    rendezvous_requests,
    repo_access,
    repo_admission,
    repo_requirements,
    runner_env,
    runner_estop,
    runner_status,
    runtime_identity,
    services,
    source_review,
    start_hold,
    start_queue,
    unsent_owner_pause,
    wait_roots,
    workspace_readiness,
    workspace_requests,
)
from . import prompt as prompts
from . import retention
from . import store as store_mod
from . import tokenledger
from . import work_slots
from .adapters import base as adapters_base
from .adapters.base import Adapter, TurnResult
from .attempt_lifecycle import AttemptLifecycle
from .chat import ChatConfigError, ChatKeeper, ChatSpec, env_digest
from .config import AgentConfig, RunnerConfig, bind_lane_write_policy
from .effects import (
    ACCESS_LABELS,
    DECISION_REQUEST_LABEL,
    REVIEW_ASSIGNMENT_REASON,
    SKIP_EVALUATE,
    SKIP_EVERY,
    SKIP_REVISION,
    Effects,
    is_ops_request,
    skip_state,
)
from .gate_coordinator import GateCoordinator
from .hostmem import LoadGate, LoadThresholds, MemoryGate, StartRamp, Thresholds
from .lane_write_policy import LaneWritePolicy
from .limit_routing import LimitRouter, ReleasedAdmission
from .merge_coordinator import MergeCoordinator
from .mesh import MeshClient, MeshError, automation_comment
from .outcome import Outcome
from .review_coordinator import ReviewCoordinator
from .runner_env import (
    CAP_REASSIGNED as CAP_REASSIGNED,
    CAP_WAIT as CAP_WAIT,
    CHAT_CHECK_SECONDS,
    CHECKOUT_PENDING as CHECKOUT_PENDING,
    DEAD_SLOT_PER_TICK as DEAD_SLOT_PER_TICK,
    EGRESS_HINT as EGRESS_HINT,
    ENV_REASON_VAR as ENV_REASON_VAR,
    FIRST_STATUS_SECONDS,
    GATE_RELEASE_MAX_RETRIES as GATE_RELEASE_MAX_RETRIES,
    GATE_RELEASE_PENDING as GATE_RELEASE_PENDING,
    GAVE_UP_REFED as GAVE_UP_REFED,
    HANDBACK_WAIT as HANDBACK_WAIT,
    HARNESS_VAR as HARNESS_VAR,
    HEADLESS_START_UNSENT as HEADLESS_START_UNSENT,
    HOLD_WAKE_GUARD_SECONDS as HOLD_WAKE_GUARD_SECONDS,
    LOOP_STREAK as LOOP_STREAK,
    MENTION_CARDS_PER_POLL,
    MENTION_LABELS,
    MENTION_LOOKBACK,
    MENTION_MAX_FAILS,
    MENTION_POLL_SECONDS,
    MERGER_NO_ACCESS as MERGER_NO_ACCESS,
    MIN_SLEEP_SECONDS as MIN_SLEEP_SECONDS,
    OPEN_CHILD,
    OVERFLOW_KEY as OVERFLOW_KEY,
    OWN_PROFILE_DAYS,
    PRECHANGE_DIGEST_VAR as PRECHANGE_DIGEST_VAR,
    PRECHANGE_TASK_MARK as PRECHANGE_TASK_MARK,
    PROFILE_VAR as PROFILE_VAR,
    PROVIDER_OUTAGE_HINT as PROVIDER_OUTAGE_HINT,
    PROVIDER_REFUSAL_ROUTE as PROVIDER_REFUSAL_ROUTE,
    PULSE_SECONDS,
    RELEASE_PENDING as RELEASE_PENDING,
    RELEASE_RETRY_SECONDS as RELEASE_RETRY_SECONDS,
    REVIEWING,
    SHIP_DUE_EVENTS,
    SHIP_DUE_RECHECK_SECONDS as SHIP_DUE_RECHECK_SECONDS,
    SHIP_DUE_TTL_SECONDS as SHIP_DUE_TTL_SECONDS,
    SLOW_TICK_SECONDS,
    STALL_MIN_SECONDS,
    STALL_TICKS,
    START_REFUSED as START_REFUSED,
    STOP_GRACE_SECONDS,
    TASK_HARNESS_VAR as TASK_HARNESS_VAR,
    TASK_PROFILE_VAR as TASK_PROFILE_VAR,
    TASK_WIDE as TASK_WIDE,
    WAKE_DEBOUNCE_SECONDS as WAKE_DEBOUNCE_SECONDS,
    WORKING,
    AlreadyRunning as AlreadyRunning,
    LockLost as LockLost,
    OutcomeRead as OutcomeRead,
    _LimitRelease,
    _turn_number as _turn_number,
    make_adapter as make_adapter,
    make_alt_adapter as make_alt_adapter,
    overflow_requested as overflow_requested,
    same_workspaces as same_workspaces,
)
from .runner_messages import addressed, mention_request
from .selection import StatusCategories, order, parse_time
from .service_supervisor import Supervisor
from .start_gate import GATE_HOLD_SECONDS, TASK_HOLD_SECONDS
from .store import ACTIVE, OPEN, Attempt, Store
from .wake import GitHub, GitLab, typed_wait
from .wake_dispatcher import WakeDispatcher
from .workspace import WorkspaceError, WorkspacePool, base_lock as maintenance_lock, workspace_execution_policy
from .workspace_coordinator import WorkspaceCoordinator

log = logging.getLogger("mesh_runner")
_EVENTS_LOCK = threading.Lock()
NOTE_SEQ_PREFIX = marks.MarkKey("note_seq:", scope=marks.TASK_SCOPE, codec=marks.INT, default=0)
MENTIONS_FLOOR = marks.MarkKey("floor", scope=marks.MENTIONS_SCOPE, codec=marks.STR, default="")
MENTION_STATE = marks.MarkKey("state", scope=marks.AgentMark(task_prefix="_mention:"), codec=marks.STR, default="")
MENTION_REPLAY_TASK = marks.MarkKey(
    "replay_task", scope=marks.AgentMark(task_prefix="_mention:"), codec=marks.STR, default=""
)
_COORDINATORS = {
    "life": ("_attempt_lifecycle", AttemptLifecycle),
    "gate": ("_gate_coordinator", GateCoordinator),
    "merge": ("_merge_coordinator", MergeCoordinator),
    "review": ("_review_coordinator", ReviewCoordinator),
    "wake": ("_wake_dispatcher", WakeDispatcher),
    "ws": ("_workspace_coordinator", WorkspaceCoordinator),
}


def _coord_for(runner, kind: str):
    attr, cls = _COORDINATORS[kind]
    if runner is None:
        return cls(None)
    coord_fn = getattr(runner, "_coord", None)
    if coord_fn is None or getattr(coord_fn, "__self__", runner) is not runner:
        runner._coord = types.MethodType(_coord_for, runner)
    coord = getattr(runner, attr, None)
    if coord is None or getattr(coord, "runner", runner) is not runner:
        coord = cls(runner)
        setattr(runner, attr, coord)
    return coord


class AgentRunner:
    _is_agent_runner = True
    _COORDINATORS = _COORDINATORS

    OWNERSHIP_LOSS = runner_env.OWNERSHIP_LOSS
    TURN_CAP_CARRY = runner_env.TURN_CAP_CARRY
    PARK_PREFIX = runner_env.PARK_PREFIX
    MESH_RELEASED_ROWS = runner_env.MESH_RELEASED_ROWS
    CONTEXT_ROTATE_MARK = runner_env.CONTEXT_ROTATE_MARK
    OWN_CUTS = runner_env.OWN_CUTS
    ADMISSION_NOTICE = runner_env.ADMISSION_NOTICE
    WAKE_READ_FAILURES = runner_env.WAKE_READ_FAILURES
    WAKE_READ_FAILURE_SPAN = runner_env.WAKE_READ_FAILURE_SPAN
    READ_FAILURES = runner_env.READ_FAILURES
    WAIT_RESOLVE = runner_env.WAIT_RESOLVE
    WAIT_RESOLVED = runner_env.WAIT_RESOLVED
    WAIT_RESOLVE_TRIES = runner_env.WAIT_RESOLVE_TRIES
    PARKED_CHECK_TRIES = runner_env.PARKED_CHECK_TRIES
    WORKSPACE_MOVES = runner_env.WORKSPACE_MOVES
    MOVED_NOTICE = runner_env.MOVED_NOTICE
    FRESH_START_REASONS = first_start.FRESH_START_REASONS
    LAUNCH_OBS_TTL = runner_env.LAUNCH_OBS_TTL
    REPO_PREFLIGHT = runner_env.REPO_PREFLIGHT
    REPO_HOLD_RECHECK_SECONDS = runner_env.REPO_HOLD_RECHECK_SECONDS

    def _coord(self, kind: str):
        return _coord_for(self, kind)

    def __init__(self, cfg: RunnerConfig, agent: AgentConfig, store: Store, mesh: MeshClient | None = None,
                 adapter: Adapter | None = None, gitlab: GitLab | None = None,
                 *, limit_router: LimitRouter | None = None):
        self._admitted_actor = lane_admission.preflight(store, cfg, agent)
        self._writer_lock = (lane_writer_lock.WriterLock.claim(agent.writer_lock)
                             if agent.writer_lock is not None else None)
        try:
            lane_transfer.assert_admitted(store, agent.name, writer_lock=self._writer_lock,
                                          pool_root=cfg.pool_root)
            self._limit_router = limit_router
            self._limit_admits: dict[str, tuple[int, tuple, ReleasedAdmission]] = {}
            self._limit_released: dict[str, _LimitRelease] = {}
            self._initialize(cfg, agent, store, mesh, adapter, gitlab)
        except BaseException:
            if self._writer_lock is not None:
                self._writer_lock.close()
            raise

    def _initialize(self, cfg: RunnerConfig, agent: AgentConfig, store: Store, mesh: MeshClient | None,
                    adapter: Adapter | None, gitlab: GitLab | None):
        self.cfg, self.agent, self.store = cfg, agent, store
        self.tokenledger = tokenledger.publisher(cfg)
        self.mesh = mesh or MeshClient(cfg.mesh_url, agent.key, basic_auth=cfg.mesh_basic_auth,
                                       bearer=cfg.extension_token)
        self.mesh.idempotency_keys = cfg.idempotency_keys
        # the Runner's own result writes on a card it holds carry that lock (checkout_fence.py)
        self.mesh.fence_for = self._fence_headers
        self.mesh.on_fence_refused = self._coord("ws").fence_refused
        self._fence_swept = False
        self._settling: str | None = None       # the attempt settle() is ending now
        # the runner decides how turns run (launch_mode); an agent may override it
        self.launch_mode = agent.launch_mode or cfg.launch_mode
        boundary = cfg.lane_write_boundary
        self._lane_write_policy = bind_lane_write_policy(cfg, agent.name)
        self._lane_tmux_socket = None if boundary is None else boundary.tmux_socket
        self._tmux = interactive.Tmux(cfg.tmux_binary, socket_path=self._lane_tmux_socket)
        self._reap_due = 0.0
        self._dead_slot_seen: dict[str, float] = {}      # slot path -> monotonic time of the last look
        self._ownership_seen: dict[str, float] = {}      # task id -> monotonic time of the last note look
        self._boot = time.time()
        self._workspace_readiness_controller = (workspace_readiness.controller(cfg)
                                               if cfg.workspace_readiness_v1 else None)
        self._watchdog_fired: set[tuple[str, int]] = set()   # (attempt, turn): one watchdog kill per turn
        # execution observations (Runner._start_observations sets the router; None = not published)
        self.observations = None
        self._obs_project: dict[str, str] = {}               # task id -> project id (one GET per task)
        self._obs_home: dict[str, dict[str, str]] = {}       # attempt id -> HOME/CODEX_HOME of its launch
        self._lane_route: dict[str, bool] = {}               # attempt id -> launched on the lane's route (no per-card one)
        # settled turns since start by (outcome source, harness); see _count_outcome
        self._outcome_sources: collections.Counter = collections.Counter()
        self._outcome_sources_lock = threading.Lock()
        self.adapter = adapter or self._launch(make_adapter(agent))
        # other harnesses the operator's routing may move this agent to (per attempt)
        self.alt_adapters = self._launch_alternates(agent, self.launch_mode)
        self._routed_harness = agent.harness
        self._config_reload_draining = False
        self._restart_drain = None
        self._drain_seen = None
        self._fleet_estop_ack = None
        self._api_routed = ""                    # the API profile the last env read routed to (api_mode)
        self.gitlab = gitlab
        self.env = runner_env.agent_env(agent)
        lane_admission.check_env(store, agent.name, self.env)
        # one gate per runner process (Runner shares it); a lone AgentRunner builds its own
        self.memgate = MemoryGate(Thresholds(cfg.memory_hold_free_pct, cfg.memory_release_free_pct,
                                             cfg.memory_hold_swap_mb, cfg.memory_release_swap_mb),
                                  settle_seconds=cfg.host_release_settle_seconds,
                                  evict_at=(cfg.interactive_evict_free_pct, cfg.interactive_evict_swap_mb),
                                  reclaim=self.reclaim_interactive_memory)
        self.loadgate = LoadGate(LoadThresholds(cfg.load_hold_per_cpu, cfg.load_release_per_cpu),
                                 settle_seconds=cfg.host_release_settle_seconds)
        self.ramp = StartRamp(cfg.host_ramp_start_interval_seconds, cfg.host_ramp_seconds,
                              (self.memgate, self.loadgate))
        self._gate_hold: dict[str, tuple[str, float]] = {}    # task -> (reason, until) from the start gate
        # attempt -> (reason, until, task updated_at, wake) of a resume the start gate refused for a human
        # decision: the resume is not re-tried (no env build, no gate run) until the card or its wake changes
        self._resume_gate_hold: dict[str, tuple] = {}
        self._gate_implementations: dict[str, str] = {}      # bytes observed before the refused hook ran
        self._neurohub_admits: dict[str, tuple] = {}         # fresh paid admit, consumed once by _spawn
        self._agent_gate_hold: tuple[str, float, str] | None = None
        self._pool_gate_hold: dict[str, dict] = {}
        self.prestart = prestart_hold.Holds(self, GATE_HOLD_SECONDS, TASK_HOLD_SECONDS, TASK_PROFILE_VAR)
        self._gate_quota_refusal: dict | None = None
        self._gate_failures: dict[tuple, int] = {}
        self._launch_obs: dict[str, tuple[str, float, launch_probe.Observation]] = {}   # task -> early candidate observation
        self._resume_hold: dict[str, float] = {}              # attempt -> until
        self._resume_hold_reason: dict[str, str] = {}         # attempt -> last hold reason while ready
        self._capacity_resume: set[str] = set()               # attempts whose resume hold came from a capacity/profile refusal
        # attempt -> task of a provider-limit hold (`limit_hold_until` mark), and the attempts whose
        # persisted hold this process has already read back (a restart must not resume before the reset)
        self._limit_hold_tasks: dict[str, str] = {}
        self._limit_hold_read: set[str] = set()
        self._start_pause_read: set[str] = set()              # START_PAUSE read back, once per attempt
        self._hold_route: str | None = None                   # routed harness when the lane hold was taken
        self._route_hold_seen: tuple[str, dt.datetime] | None = None   # (route reason, first seen) of the lane
        # attempt -> (holder attempt, holder slot path, recheck at): resume held because its branch is
        # checked out in a slot of a live attempt; eligible again when that attempt ends or frees the slot
        self._branch_wait: dict[str, tuple[str, str, float]] = {}
        self._hold_log_at: dict[tuple[str, str], tuple[str, float]] = {}   # (task8, episode) -> (reason, last logged)
        self._inventory_failures: dict[tuple, int] = {}       # (attempt, config repos) -> refusals
        self._start_held = False
        self._overflow_feed: str | None = None    # the card whose admit asked for an overflow feed now
        self._overflow_reason = ""                # that admit's hold, on record only if the feed does not start it
        self._overflow_attempt: str | None = None  # the attempt the overflow feed made, if it got that far
        self._gate_asked = False
        # task -> the _task_backoff deadline a spent turn budget set; it counts only while that
        # very deadline is the task's current backoff (any later backoff replaces it)
        self._budget_backoff: dict[str, float] = {}
        self._gate_task_only = False                          # the last gate hold was for one task only
        self._gate_pool_held = ""                             # pool ref of the last pool-scoped gate hold
        self._mentions_at = -1e18
        self._mention_fails: dict[str, int] = {}
        self.chat: ChatKeeper | None = None
        self._chat_due = 0.0
        self._chat_checking = False              # inside _chat_between: no nested check
        self._chat_error = ""
        self._chat_hold = ""
        self._chat_harness = agent.harness
        self._chat_commands: dict[str, list[str]] = {}
        if agent.chat.get("session"):
            c = agent.chat
            command = list(c.get("command") or [])
            if not command:
                if agent.harness != "claude":
                    raise ChatConfigError(f"{agent.name}: chat.command is required for harness {agent.harness}")
                command = [agent.binary or "claude", *agent.args]
            # the harness the standing session runs: its own command's binary, else the base harness
            self._chat_harness = next((h for h in ("claude", "codex")
                                       if os.path.basename(str(command[0])) == h), agent.harness)
            # the command per harness the routing may move the agent to: a gone session is started
            # with the routed harness's command instead of waiting for the route to come back
            self._chat_commands = {str(h): [str(x) for x in cmd]
                                   for h, cmd in (c.get("commands") or {}).items() if cmd}
            self._chat_commands[self._chat_harness] = command
            self.chat = ChatKeeper(ChatSpec(session=str(c["session"]), command=command,
                                            idle_command=list(c.get("idle_command") or []),
                                            max_age_hours=float(c.get("max_age_hours", 0)),
                                            adopt=bool(c.get("adopt", False)),
                                            tmux=[cfg.tmux_binary, *list(c.get("tmux_args") or [])]),
                                   agent.name, agent.profile_dir, cfg.state_dir,
                                   write_policy=self._lane_write_policy, tmux_socket=self._lane_tmux_socket)
        self.pool = WorkspacePool(store, cfg.pool_root, agent.repos, agent.identity, env=self.env,
                                  owner=agent.name, min_free_gb=cfg.min_free_gb,
                                  checkpoint_exclude_names=cfg.checkpoint_exclude_names,
                                  archive_root=cfg.archive_root,
                                  archive_require_mount=cfg.archive_require_mount,
                                  writer_lock=self._writer_lock, write_policy=self._lane_write_policy)
        self.pool.between = self._between_repos
        # Mesh repository_access, last-known-good from the Store (survives a restart during an outage)
        self.access = repo_access.AccessKeeper(store, agent.name)
        self._apply_access()
        self.cats = StatusCategories(self.mesh)
        self.effects = Effects(self.mesh, self.cats, agent.name, enabled=cfg.mesh_effects, store=store,
                               decision_metadata_recipients=tuple(cfg.decision_request_metadata_only_recipients),
                               answer_marker=(agent.decision_wake or cfg.decision_wake) == "answer",
                               decision_reuse_hours=cfg.decision_reuse_hours,
                               identical_no_reopen=cfg.decision_identical_no_reopen)
        self.procs: dict[str, subprocess.Popen] = {}
        self.me: dict = {}
        self._cap_sync_pending = agent.max_parallel > 0
        self.owners = TaskOwners()               # shared with the Runner: task id -> agent name
        self.lanes: list | None = None           # every lane of this process (set by the Runner): None = unknown
        self.ship_due = ShipDue()                # shared with the Runner: cards handed back, looked at between steps
        self._ship_pass = False                  # inside _ship_due_pass: no nested pass
        self._release_pass = False               # inside _release_ended_pass: no nested pass
        self._settle_armed = False               # this tick's settle step ran: the passes may act
        self._gate_returned: set[tuple[str, int]] = set()   # (attempt, turn): gate back before its settle
        self._held_ended: set[tuple[str, int]] = set()      # (attempt, turn): ended, the settle step decides
        self._prechange_end_meta: dict[str, dict[str, str]] = {}   # attempt id -> attested actual model/family
        self._task_profile = ""
        self._prechange_digest = ""
        self._env_task_id = ""
        self._prechange_tasks: dict[str, str] = {}
        self._ship_declared: set[str] = set()    # cards a pass declared during this start phase (stale feed rows)
        self._last_beat: dict[str, float] = {}
        self._closed_seen: set[str] = set()      # attempts whose closed card the beat saw once
        self._last_wake_check: dict[str, float] = {}
        self._wait_worktrees_to_reconcile = {
            a.id for a in store.by_state(agent.name, ("waiting",)) if a.workspaces
        }
        # keyed (attempt id, what): a success of one step (wake) must not reset
        # the failure count of another (workspace-suspend) on the same attempt
        self._errors: dict[tuple[str, str], int] = {}
        self._quarantine: dict[tuple[str, str], float] = {}
        self._checkpoint_quarantine: dict[tuple[str, str], dict] = {}
        self._strikes: dict[tuple[str, str], int] = {}
        self._task_backoff: dict[str, float] = {}
        self._input_checked: dict[str, tuple[str, float, bool]] = {}   # task -> (cap record at, mono, changed)
        self._cap_wake_reasons: dict[str, str] = {}      # task -> why its cap wait ended (logged at the start)
        self._cap_day_logged: set[tuple[str, str]] = set()           # (task, UTC day) of a logged cap wake
        # task -> (the _task_backoff deadline it belongs to, the input fingerprint taken when that
        # backoff was set). Only a backoff set by _backoff_on_input is recorded; every other backoff
        # of the task replaces the deadline and so voids the record.
        self._backoff_inputs: dict[str, tuple[float, dict]] = {}
        self._backoff_checked: dict[str, tuple[float, float, bool]] = {}   # task -> (deadline, mono, changed)
        self._skips_due = 0.0
        self.queue_cleanup = queue_cleanup.QueueCleanup()
        self._review_assignment_waits: dict[str, dict] = {}  # fresher task detail than the queue feed
        self._queue_seen: tuple[int, str] | None = None
        self._start_error = ""
        self._pool_hold, self._pool_hold_logged = "", False
        self._starts_paused_until = 0.0
        self._last_recheck = 0.0
        self._hold_cache: dict[str, tuple[str, float, str]] = {}   # task -> (updated_at, mono, verdict)
        # task -> (next-action generation, its projection) cleared for one prep start
        self._prep_pending: dict[str, tuple[str, dict]] = {}
        self._hold_deadline: dict[str, float] = {}   # task -> monotonic time a cached hold must be re-read
        self._review_why: dict[str, dict] = {}   # task -> why its own work is fed back (event/since/unreviewed_hours)
        self._merge_jobs: dict[str, dict] = {}      # attempt id -> a merge gate run (thread, result)
        self._merge_job_service = False     # run_forever delegates pinned job waits to their own observer
        self._parked_checked: dict[str, int] = {}   # attempt:wait generation -> parked re-check tries (0 = done)
        self._read_failures: dict[str, dict] = {}   # attempt id -> consecutive wake read failures
        self._gitlab_down_until = 0.0
        self._open_mr_checked: dict[str, float] = {}   # attempt id -> monotonic time of its next open-MR check
        self._gitlab_unreadable: dict[tuple[str, str], float] = {}   # (kind, target) -> skip until (4xx)
        self._hold_logged: dict[str, str] = {}              # task -> the hold reason last logged
        self._repo_hold_checked: dict[str, tuple[str, float, str]] = {}   # task -> (updated_at, mono, verdict)
        # backoffs set by an access refusal (no_membership, undeclared, missing clone): a new Mesh
        # revision drops exactly these, so a grant starts the card on the next tick, not after 15 min
        self._access_backoff: dict[str, float] = {}       # task -> the _task_backoff deadline it set
        self._access_resume_hold: dict[str, float] = {}   # attempt -> the _resume_hold deadline it set
        self.preamble = prompts.load_preamble(agent.preamble_file) if agent.preamble_file else ""
        # names whose old pause marker could not become a token at start (op_pause.migrate_legacy); the Runner
        # shares one set with every lane. A lone AgentRunner migrated nothing and reads no marker.
        self.legacy_pause: set[str] = set()
        self._merge_coordinator = MergeCoordinator(self)
        self._review_coordinator = ReviewCoordinator(self)
        self._wake_dispatcher = WakeDispatcher(self)
        self._gate_coordinator = GateCoordinator(self)
        self._attempt_lifecycle = AttemptLifecycle(self)
        self._workspace_coordinator = WorkspaceCoordinator(self)

    @property
    def life(self) -> lifecycle.AttemptStateMachine:
        """The attempt state machine over the current ``store``: every state write goes through it. Built on
        each access, so it always writes to the store this runner holds now (a lane may be handed the
        runner's shared store after construction)."""
        ledger = getattr(self, "tokenledger", None)
        return lifecycle.AttemptStateMachine(self.store, partial(ledger.ended, self) if ledger else None)

    # ------------------------------------------------------------------ helpers
    def paused(self) -> bool:
        """Operator pause: config ``paused`` or any operation token under <state_dir>/pause.d (see
        op_pause; the old marker <state_dir>/pause/<agent> became the token ``legacy-pause-file`` at start
        and is read only where that failed). Paused agents start and resume nothing; waits are still tracked."""
        return self._restart_drain is not None or self._name_paused(self.agent)

    def _name_paused(self, agent: AgentConfig, *, has_token: bool | None = None) -> bool:
        if has_token is None:
            has_token = op_pause.any_token(self.cfg.state_dir, agent.name)
        return (agent.paused or has_token
                or op_pause.legacy_paused(self.cfg.state_dir, agent.name, self.legacy_pause))

    def pause_status(self) -> dict:
        """Publish the current pause state without the lane's store or workspace locks."""
        agent = self.agent
        details = op_pause.details(self.cfg.state_dir, agent.name)
        return {"paused": self._restart_drain is not None or self._name_paused(agent, has_token=bool(details)),
                "pause_tokens": [d["token"] for d in details], "pause_token_details": details}

    def emit(self, kind: str, a: Attempt | None = None, **detail) -> None:
        """One JSON line per lifecycle event, for metrics and audits."""
        row = {"at": store_mod.iso(), "agent": self.agent.name, "kind": kind}
        if a is not None:
            row.update(task=a.task_id, attempt=a.id, turn=a.turns, work_class=a.work_class)
            if kind == "wait" and a.state == "waiting":
                row["wait_temp"] = self._coord("wake").wait_temperatures([a])[a.id]
        row.update(detail)
        try:
            path = self.cfg.state_dir / "events.jsonl"
            with _EVENTS_LOCK:                  # agents emit from parallel threads
                if path.exists() and path.stat().st_size > 50 * 1024 * 1024:
                    path.replace(path.with_suffix(".jsonl.1"))
                with open(path, "a") as fh:
                    fh.write(json.dumps(row, ensure_ascii=False) + "\n")
        except OSError as e:
            log.warning("event log: %s", e)

    def _launch_alternates(self, agent: AgentConfig, mode: str) -> dict[str, Adapter]:
        return {h: self._launch(make_alt_adapter(h, spec), mode=mode)
                for h, spec in agent.alt.items() if h != agent.harness}

    def _launch(self, base: Adapter, *, mode: str | None = None) -> Adapter:
        admission = self.cfg.artifact_peer_admission
        isolated = self.cfg.isolated_operation
        fresh_pane = self._lane_write_policy is not None and (
            (admission is not None and self.agent.name in admission.broker_sockets
             and self.agent.name not in admission.headless_task_routes)
            or (isolated is not None and self.agent.name == isolated.lane)
        )
        return interactive.wrap(base, self.agent.name, mode or self.launch_mode, self.cfg.state_dir,
                                self.cfg.tmux_binary, self.cfg.interactive_max_sessions,
                                background_wait_minutes=self.cfg.background_wait_minutes,
                                memory_floor=(self.cfg.memory_hold_free_pct, self.cfg.memory_hold_swap_mb),
                                memory_evict_at=(self.cfg.interactive_evict_free_pct, self.cfg.interactive_evict_swap_mb),
                                write_policy=self._lane_write_policy, tmux_socket=self._lane_tmux_socket,
                                fresh_pane=fresh_pane)

    def reap_interactive(self) -> None:
        """Close interactive sessions nobody will use warm (see interactive.reap). Runs in
        either launch mode: windows left from an interactive period are closed too."""
        if time.monotonic() < self._reap_due:
            return
        self._reap_due = time.monotonic() + interactive.REAP_EVERY_SECONDS
        try:
            interactive.reap(self._tmux, self.store, self.cfg.state_dir, self.agent.name,
                             self.cfg.interactive_idle_minutes, OPEN, ACTIVE,
                             close_on_wait_kinds=self.cfg.interactive_close_on_wait_kinds)
        except (OSError, ValueError, subprocess.SubprocessError) as e:
            log.warning("%s: interactive sessions: %s", self.agent.name, e)
        self.memgate.check()

    def reclaim_interactive_memory(self, reading, read, under_pressure):
        return interactive.reclaim_memory(self._tmux, self.store.path, self.cfg.state_dir,
                                          reading, read, under_pressure)

    def close_interactive_wait(self, a: Attempt) -> None:
        kinds = self.cfg.interactive_close_on_wait_kinds
        if not interactive.closes_on_wait(a.wait, kinds):
            return
        if not interactive.agent_dir(self.cfg.state_dir, self.agent.name).is_dir():
            return
        try:
            interactive.close_waiting(self._tmux, self.store, self.cfg.state_dir, self.agent.name, a.id, kinds)
        except (OSError, ValueError, subprocess.SubprocessError) as e:
            log.warning("%s: interactive wait closure: %s", self.agent.name, e)

    def headless_task_route(self, task_id: str):
        admission = self.cfg.artifact_peer_admission
        route = admission.headless_task_routes.get(self.agent.name) if admission else None
        return route if route is not None and task_id in route.task_ids else None

    def task_adapter(self, harness: str, task_id: str) -> Adapter:
        adapter = self.adapter_for(harness)
        route = self.headless_task_route(task_id) if harness == "codex" else None
        if route is None:
            return adapter
        native = copy(adapter.base if isinstance(adapter, interactive.InteractiveAdapter) else adapter)
        native.binary = route.binary
        return native

    def adapter_for(self, harness: str) -> Adapter:
        if harness == self.agent.harness:
            return self.adapter
        got = self.alt_adapters.get(harness)
        if got is None:
            log.warning("%s: harness %s is not configured any more; using %s", self.agent.name, harness,
                        self.agent.harness)
            return self.adapter
        return got


    def _check_runtime_identity(self, env) -> None:
        _coord_for(self, "gate").check_runtime_identity(env)

    def _fresh_env(self, task_id: str = "", reason: str = "", *, scoped_harness: str = "") -> dict[str, str]:
        return _coord_for(self, "gate").fresh_env(task_id, reason, scoped_harness=scoped_harness)


    def _task_route(self, task_id: str) -> str:
        return _coord_for(self, "gate").task_route(task_id)

    def _read_chat_env(self) -> dict[str, str]:
        return _coord_for(self, "gate").read_chat_env()

    def _read_env(self, task_id: str = "", task_harness: str = "",
                  chat_harnesses: list[str] | None = None, reason: str = "") -> dict[str, str]:
        return _coord_for(self, "gate").read_env(task_id, task_harness, chat_harnesses, reason)

    def _route_env(self, env: dict[str, str]) -> tuple[dict[str, str], str, object]:
        return _coord_for(self, "gate").route_env(env)

    def _apply_env(self, env: dict[str, str], task_route: str = "", *, task_id: str = "") -> dict[str, str]:
        return _coord_for(self, "gate").apply_env(env, task_route, task_id=task_id)

    @property
    def agent_id(self) -> str:
        return self.me.get("id", "")

    @property
    def own_handles(self) -> tuple[str, ...]:
        """Every handle an ``@``-mention of this lane may use: the runner's lane name, the Mesh agent's name
        and slug. They differ when a lane runs a Mesh agent under another name (lane ``ops-vc`` runs Mesh agent
        ``ops``): a comment addressed ``@ops`` is addressed to it, and a wake filter that knew only the
        lane name slept through such a question."""
        out: list[str] = []
        for h in (self.agent.name, (self.me or {}).get("name"), (self.me or {}).get("slug")):
            h = str(h or "").strip()
            if h and h.casefold() not in {x.casefold() for x in out}:
                out.append(h)
        return tuple(out)

    def cap(self) -> int:
        if self.agent.max_parallel > 0:
            return self.agent.max_parallel
        return max(1, int(self.me.get("max_concurrent_tasks") or 1))

    def log_dir(self) -> Path:
        d = self.cfg.state_dir / "logs" / self.agent.name
        d.mkdir(parents=True, exist_ok=True, mode=0o700)
        return d


    def _guard(self, a: Attempt, what: str, fn) -> None:
        _coord_for(self, "gate").guard(a, what, fn)


    def _suspend_workspaces(self, a: Attempt, site: str) -> None:
        _coord_for(self, "ws").suspend_workspaces(a, site)


    def _step_event(self, a: Attempt, kind: str, detail: str) -> None:
        """Journal a step's failure without failing the tick: the store may be what failed (a locked
        database), and the step's error is already counted and logged. One attempt's step stays
        one attempt's step; every other card of the lane still ticks."""
        try:
            self.store.event(a.id, kind, detail)
        except sqlite3.Error as err:
            log.warning("%s: #%s %s not journaled: %s", self.agent.name, a.task8, kind, err)


    def _comment(self, task_id: str, text: str, *, key: str) -> bool:
        """A runner note on the task. ``key`` names the write (kind and attempt/turn, or day, or the
        note's sequence number) for its Idempotency-Key, never its text: a note rebuilt after a
        restart with other figures keeps the key of its first send and is counted as written.
        True when Mesh took it."""
        try:
            self.mesh.add_comment(task_id, "[runner] " + text, key=key)
            return True
        except MeshError as e:
            log.warning("%s: comment on #%s failed: %s", self.agent.name, task_id[:8], e)
            return False

    def _marks(self) -> marks.MarkStore:
        return marks.MarkStore(self.store, agent=self.agent.name)

    def _note_key(self, task_id: str, kind: str) -> str:
        """Key of the next note of ``kind`` on the task that has no attempt and turn to name it:
        the kind and how many such notes were delivered before. Never the note's facts: a diagnosis
        rebuilt with other facts after a restart between send and answer keeps the key of its first
        send, so Mesh replays it instead of posting a second one."""
        n = max(0, self._marks().get(NOTE_SEQ_PREFIX.subkey(kind), task_id))
        return f"{kind}|{task_id}|{n}"

    def _note_delivered(self, task_id: str, kind: str) -> None:
        """Count a delivered note of ``kind``: the next one gets the next key."""
        key = NOTE_SEQ_PREFIX.subkey(kind)
        mark_store = self._marks()
        n = max(0, mark_store.get(key, task_id))
        mark_store.set(key, n + 1, task_id)

    def _task(self, task_id: str) -> dict | None:
        try:
            t = self.mesh.task(task_id)
        except MeshError as e:
            if e.status in (404, 410):
                return None
            raise
        return t.get("task", t) if isinstance(t, dict) else None

    def _still_ours(self, task: dict | None, mode: str = "work") -> bool:
        """The task still belongs to this attempt: assigned to the agent and in the
        statuses the attempt works in (todo/in_progress, or review for a review)."""
        if not task:
            return False
        if mode == source_review.MODE:
            unit = source_review.unit_for(self, task["id"])
            return bool(unit and source_review.source_allowed(self, unit, task))
        assignee = task.get("assignee_id") or (task.get("assignee") or {}).get("id")
        return assignee == self.agent_id and self.cats.category(task) in (REVIEWING if mode == "review" else WORKING)

    def _gate_decision_for(self, task: dict | None, consume: bool = False, attempt_id: str = "") -> str:
        return _coord_for(self, "gate").gate_decision_for(task, consume, attempt_id)

    def _turns_of(self, attempt_id: str) -> int:
        return _coord_for(self, "life").turns_of(attempt_id)

    def _launched_since(self, attempt_id: str, base: str) -> bool:
        return _coord_for(self, "life").launched_since(attempt_id, base)

    def _record_launch(self, a: Attempt, resume: bool, delivery: str = "") -> str:
        return _coord_for(self, "life").record_launch(a, resume, delivery)


    def _note_ownership_loss(self, a: Attempt, task: dict | None) -> None:
        _coord_for(self, "ws").note_ownership_loss(a, task)


    def _ownership_checkpoint_note(self, task_id: str, task: dict, attempt_id: str = "") -> tuple:
        return _coord_for(self, "ws").ownership_checkpoint_note(task_id, task, attempt_id)

    def _ownership_checkpoints(self, a: Attempt, task: dict) -> list[dict]:
        return _coord_for(self, "ws").ownership_checkpoints(a, task)


    def _turn_cap_carry(self, task_id: str, attempt_id: str = "") -> tuple[frozenset[str], dict[str, str]]:
        return _coord_for(self, "ws").turn_cap_carry(task_id, attempt_id)

    def _workspace_candidate_fits(self, task: dict, mode: str) -> bool:
        return _coord_for(self, "ws").workspace_candidate_fits(task, mode)

    def _ownership_return_verdict(self, a: Attempt, task: dict) -> tuple[str, str, dict]:
        return _coord_for(self, "ws").ownership_return_verdict(a, task)


    def _handed_back(self, task: dict | None) -> bool:
        return _coord_for(self, "life").handed_back(task)

    def _comments(self, task_id: str) -> list[dict]:
        try:
            return self.mesh.comments(task_id)
        except MeshError:
            return []

    def _queue_source(self, task: dict, checked: float):
        if not queue_wait.eligible(task, self.agent_id, self.cfg.hold_labels):
            return None
        # Unlike _comments, a failed read cannot silently reuse an older source.
        found = queue_wait.source(task, self.mesh.comments(task["id"]), self.agent_id, checked,
                                  self.cfg.hold_labels)
        if found and found["observed_at"] < queue_wait.floor(self.store, self.agent.name, task["id"]):
            # A read that shows only an older request than one already served is partial
            # (a comment page that came back empty): never re-arm or re-deliver the old one.
            return None
        return found

    def _anchor(self, comments: list[dict]) -> str:
        """A point in Mesh's own clock: the newest comment's created_at. Using the
        server's timestamps avoids losing or double-reading comments on clock skew."""
        times = [c.get("created_at") for c in comments if c.get("created_at")]
        if times:
            return max(times)
        return store_mod.iso(store_mod.now() - dt.timedelta(minutes=2))

    def _release_checkout(self, a: Attempt) -> None:
        _coord_for(self, "ws").release_checkout(a)

    # ------------------------------------------------------------------ checkout fence
    def _fence(self) -> checkout_fence.FenceDir:
        return _coord_for(self, "ws").fence()

    def _publish_fence(self, a: Attempt, *, require_revision: bool = False) -> bool:
        return _coord_for(self, "ws").publish_fence(a, require_revision=require_revision)


    def _fence_headers(self, task_id: str) -> dict:
        return _coord_for(self, "ws").fence_headers(task_id)


    def _safe_task(self, task_id: str) -> dict | None:
        try:
            return self._task(task_id)
        except MeshError:
            return None

    def _lock_loss_reason(self, a: Attempt, task: dict | None, body=None) -> str:
        return _coord_for(self, "ws").lock_loss_reason(a, task, body)

    def _lock_lost(self, a: Attempt, why: str, task: dict | None = None) -> None:
        _coord_for(self, "ws").lock_lost(a, why, task)


    def _lock_loss_stop(self, a: Attempt) -> str | None:
        return _coord_for(self, "ws").lock_loss_stop(a)


    # Mesh turn-outcome rows whose command released the caller's checkout in the same step: wait_for,
    # ask_agent and ask_human record a "wait" row, finish_task and hand_off a done/review/handoff row.
    # Only continue_next ("next") keeps the lease.

    def _forget_lease_mesh_released(self, a: Attempt, outcome: Outcome | None) -> None:
        _coord_for(self, "ws").forget_lease_mesh_released(a, outcome)


    def _no_outcome_window(self, a: Attempt) -> dt.datetime | None:
        return _coord_for(self, "life").no_outcome_window(a)

    def _close_no_outcome_window(self, a: Attempt) -> None:
        _coord_for(self, "life").close_no_outcome_window(a)

    def _late_outcome(self, a: Attempt, task: dict) -> bool:
        return _coord_for(self, "life").late_outcome(a, task)


    def _read_pending(self, task_id: str) -> dict | None:
        return _coord_for(self, "ws").read_pending(task_id)

    def _write_pending(self, task_id: str, data: dict | None) -> None:
        _coord_for(self, "ws").write_pending(task_id, data)


    def retry_releases(self) -> None:
        _coord_for(self, "ws").retry_releases()

    def _pending_checkout(self, a: Attempt) -> tuple[str, str] | None:
        return _coord_for(self, "ws").pending_checkout(a)

    def _acquire(self, a: Attempt, *, fresh_once: bool = False, replay_only: bool = False) -> bool:
        return _coord_for(self, "ws").acquire(a, fresh_once=fresh_once, replay_only=replay_only)

    def _finish(self, a: Attempt, state: str, note: str = "", report: bool = False,
                lock_lost: bool = False, emit: bool = True) -> None:
        _coord_for(self, "life").finish(a, state, note, report, lock_lost, emit)

    def _observe_start(self, a: Attempt, adapter, native_argv: list[str], env: dict) -> None:
        _coord_for(self, "life").observe_start(a, adapter, native_argv, env)

    def _keep_launch_home(self, a: Attempt, env: dict) -> None:
        _coord_for(self, "life").keep_launch_home(a, env)

    def _observed_turn(self, a: Attempt, r: TurnResult) -> tuple[dict, str]:
        return _coord_for(self, "life").observed_turn(a, r)

    @staticmethod
    def _prechange_attestation(a: Attempt, r: TurnResult,
                               observed: tuple[dict, str] | None) -> dict[str, str]:
        return AttemptLifecycle.prechange_attestation(a, r, observed)

    def _sync_profile_runtime(self, a: Attempt, r: TurnResult, observed: tuple[dict, str] | None = None) -> None:
        _coord_for(self, "life").sync_profile_runtime(a, r, observed)

    def _observe_settle(self, a: Attempt, r: TurnResult, observed: tuple[dict, str] | None = None) -> None:
        _coord_for(self, "life").observe_settle(a, r, observed)


    def _report_spend(self, a: Attempt, r: TurnResult) -> float | None:
        return _coord_for(self, "life").report_spend(a, r)


    def _completion_line(self, a: Attempt) -> str:
        return _coord_for(self, "life").completion_line(a)

    # ------------------------------------------------------------------ turns
    def _auth_profile_id(self, harness: str, env: dict[str, str]) -> str:
        return _coord_for(self, "gate").auth_profile_id(harness, env)

    def _auth_blocked(self, a: Attempt, env: dict[str, str]) -> str:
        return _coord_for(self, "gate").auth_blocked(a, env)


    def _launch_ready(self, a: Attempt, env: dict[str, str], expect: tuple[str, ...]) -> bool:
        return _coord_for(self, "gate").launch_ready(a, env, expect)


    def _neurohub_rule_eligible(self, task_id: str, mode: str = "work") -> bool:
        return _coord_for(self, "gate").neurohub_rule_eligible(task_id, mode)

    def _neurohub_work_rule_eligible(self, task_id: str, mode: str,
                                     attempt: Attempt | None = None) -> bool:
        return _coord_for(self, "gate").neurohub_work_rule_eligible(task_id, mode, attempt)

    def _neurohub_work_scope(self, a: Attempt, env: dict) -> bool:
        return _coord_for(self, "gate").neurohub_work_scope(a, env)


    def _workspace_free_candidate(self, task: dict, mode: str) -> bool:
        return _coord_for(self, "gate").workspace_free_candidate(task, mode)


    @staticmethod
    def _is_prechange_gate(gate: dict | None) -> bool:
        return GateCoordinator.is_prechange_gate(gate)


    def _remember_prechange_task(self, task_id: str, profile: str = "", digest: str = "",
                                 harness: str = "", mode: str = "") -> None:
        _coord_for(self, "gate").remember_prechange_task(task_id, profile, digest, harness, mode)

    def _prechange_task_status(self, task_id: str, mode: str = "", *,
                               task: dict | None = None,
                               comments: list[dict] | None = None) -> tuple[str, str]:
        return _coord_for(self, "gate").prechange_task_status(task_id, mode, task=task, comments=comments)

    def _is_prechange_task(self, task_id: str, mode: str = "", *,
                           task: dict | None = None, comments: list[dict] | None = None) -> bool:
        return _coord_for(self, "gate").is_prechange_task(task_id, mode, task=task, comments=comments)

    def _prechange_env_mismatch(self, gate: dict | None, env: dict[str, str] | None, harness: str,
                                *, task_id: str = "", mode: str = "") -> str:
        return _coord_for(self, "gate").prechange_env_mismatch(gate, env, harness, task_id=task_id, mode=mode)

    def _hold_task_env(self, a: Attempt, note: str, expect: tuple[str, ...], *, profile: str = "") -> None:
        _coord_for(self, "gate").hold_task_env(a, note, expect, profile=profile)

    def _spawn(self, a: Attempt, prompt_text: str, resume: bool, expect: tuple[str, ...],
               first_prompt=None, before_spawn=None, env=None, prompt_is_complete=False,
               handoff_guard=None, shared_permit=None, rendezvous_record=None) -> bool:
        return _coord_for(self, "life").spawn(a, prompt_text, resume, expect, first_prompt, before_spawn, env, prompt_is_complete, handoff_guard, shared_permit, rendezvous_record)

    def _spawn_admitted(self, a: Attempt, prompt_text: str, resume: bool, expect: tuple[str, ...],
               first_prompt=None, before_spawn=None, env=None, prompt_is_complete=False,
               handoff_guard=None, shared_permit=None, rendezvous_record=None) -> bool:
        return _coord_for(self, "life").spawn_admitted(a, prompt_text, resume, expect, first_prompt, before_spawn, env, prompt_is_complete, handoff_guard, shared_permit, rendezvous_record)

    # ------------------------------------------------------------------ API mode (api_mode.py)


    def _settle_api(self, a: Attempt, r: TurnResult, base: float | None = None) -> None:
        _coord_for(self, "gate").settle_api(a, r, base)


    def _record_authentication_failure(self, a: Attempt, auth_only: bool, verification: bool = False) -> str:
        return _coord_for(self, "gate").record_authentication_failure(a, auth_only, verification)

    def _outage_paused(self) -> bool:
        return _coord_for(self, "gate").outage_paused()

    def _provider_outage(self, a: Attempt, task: dict, public_error: str, fleet_pause: bool = True) -> None:
        _coord_for(self, "gate").provider_outage(a, task, public_error, fleet_pause)

    def _authentication_failed(self, a: Attempt, profile: str, current_route: bool = False) -> None:
        _coord_for(self, "gate").authentication_failed(a, profile, current_route)


    def _harness_held(self, a: Attempt, harness: str) -> bool:
        return _coord_for(self, "gate").harness_held(a, harness)


    def _start_fingerprint(self, harness: str, task_id: str) -> str:
        return _coord_for(self, "gate").start_fingerprint(harness, task_id)

    def _start_refusal_held(self, a: Attempt, harness: str) -> bool:
        return _coord_for(self, "gate").start_refusal_held(a, harness)

    def _signal_start_hold(self, harness: str, held: dict, reasons: list[str] | None = None) -> int:
        return _coord_for(self, "gate").signal_start_hold(harness, held, reasons)

    @property
    def merge_enabled(self) -> bool:
        """``WAIT merge:`` needs the configured gate command and a GitLab to read the merge request from."""
        return bool(self.cfg.merge_command) and self.gitlab is not None

    def _default_baseline(self, out: Outcome) -> Outcome:
        return _coord_for(self, "life").default_baseline(out)


    def _read_outcome(self, a: Attempt, result: TurnResult, comments: list[dict]) -> OutcomeRead:
        return _coord_for(self, "life").read_outcome(a, result, comments)

    def _typed_outcome(self, a: Attempt, started: dt.datetime | None, *, prompt_wait: bool = False):
        return _coord_for(self, "life").typed_outcome(a, started, prompt_wait=prompt_wait)

    def _turn_over(self, a: Attempt) -> bool:
        return _coord_for(self, "life").turn_over(a)


    def _watch_progress(self, a: Attempt, started: float) -> None:
        _coord_for(self, "life").watch_progress(a, started)


    def _close_window(self, a: Attempt) -> None:
        _coord_for(self, "life").close_window(a)

    def _turn_wall_start(self, a: Attempt) -> str:
        return _coord_for(self, "life").turn_wall_start(a)


    def _kill(self, a: Attempt) -> None:
        _coord_for(self, "life").kill(a)

    def settle(self, a: Attempt, mesh_wait: OutcomeRead | None = None) -> None:
        _coord_for(self, "life").settle(a, mesh_wait)

    def _settle(self, a: Attempt, mesh_wait: OutcomeRead | None = None) -> None:
        _coord_for(self, "life")._settle(a, mesh_wait)

    def _settle_outcome(self, a: Attempt, task: dict, result: TurnResult, comments: list[dict],
                        read: OutcomeRead, late: bool = False) -> None:
        _coord_for(self, "life").settle_outcome(a, task, result, comments, read, late)

    def _defer_outcome_read(self, a: Attempt) -> None:
        _coord_for(self, "life").defer_outcome_read(a)

    def _count_outcome(self, a: Attempt, read: OutcomeRead, outcome: Outcome | None) -> None:
        _coord_for(self, "life").count_outcome(a, read, outcome)

    def outcome_sources(self) -> dict[str, dict[str, int]]:
        return _coord_for(self, "life").outcome_sources()


    def _no_outcome(self, a: Attempt, task: dict, outcome: Outcome | None, late: str = "",
                    seen: str = "") -> None:
        _coord_for(self, "life").no_outcome(a, task, outcome, late, seen)


    def _route_ask(self, a: Attempt, task: dict, outcome: Outcome, wait: dict, at: str) -> str:
        return _coord_for(self, "life").route_ask(a, task, outcome, wait, at)


    def _switch_on_auth(self, a: Attempt, profile: str, current_route: bool = False) -> bool:
        return _coord_for(self, "gate").switch_on_auth(a, profile, current_route)


    def _switch_on_limit(self, a: Attempt, limit: dict | None = None) -> bool | None:
        return _coord_for(self, "gate").switch_on_limit(a, limit)


    @staticmethod
    def _limit_admission_binding(a: Attempt, gate: dict) -> tuple | None:
        return GateCoordinator.limit_admission_binding(a, gate)


    def _end_limit_streak(self, a: Attempt) -> None:
        _coord_for(self, "gate").end_limit_streak(a)

    def _resume_hold_until(self, a: Attempt) -> float:
        return _coord_for(self, "gate").resume_hold_until(a)


    def _set_resume_hold(self, a: Attempt, until: float, reason: str = "") -> None:
        _coord_for(self, "gate").set_resume_hold(a, until, reason)

    def _clear_resume_hold(self, attempt_id: str) -> None:
        _coord_for(self, "gate").clear_resume_hold(attempt_id)

    def _resume_holds(self, attempts: list[Attempt]) -> dict[str, str]:
        return _coord_for(self, "gate").resume_holds(attempts)


    def _record_rate_limit(self, a: Attempt, result: TurnResult) -> None:
        _coord_for(self, "gate").record_rate_limit(a, result)

    def _lead_chain(self, task: dict) -> tuple[list[dict], list[str]]:
        return _coord_for(self, "life").lead_chain(task)


    # ---------------------------------------------------- caps: back to the queue, restart on input
    def _cap_wait(self, task_id: str) -> dict | None:
        return _coord_for(self, "gate").cap_wait(task_id)


    def _input_fingerprint(self, task: dict) -> dict:
        return _coord_for(self, "gate").input_fingerprint(task)


    def _handback_wait(self, task_id: str) -> dict | None:
        return _coord_for(self, "life").handback_wait(task_id)


    def _merge_cap_event(self, wait: dict) -> str:
        """Event text for a declared ``merge`` wait of a capped task."""
        return _coord_for(self, "merge").merge_cap_event(wait)

    def _declared_wait_event(self, task: dict, wait: dict) -> str:
        """Event text when the declared pipeline / merge request wait is satisfied now, else ''."""
        return _coord_for(self, "wake").declared_wait_event(task, wait)


    def _inputs_changed(self, task: dict, rec: dict) -> bool:
        return _coord_for(self, "gate").inputs_changed(task, rec)

    def _backoff_on_input(self, task: dict, until: float) -> None:
        _coord_for(self, "gate").backoff_on_input(task, until)


    def _unavailable(self, name: str, agent_id: str = "") -> str:
        return _coord_for(self, "life").unavailable(name, agent_id)

    def _free_peer(self, task: dict) -> tuple[AgentConfig, dict] | None:
        return _coord_for(self, "life").free_peer(task)


    def _requeue_on_event(self, task: dict, kind: str, banner: str, why: str, a: Attempt | None = None,
                          fp: dict | None = None, keep_lane: bool = False) -> bool:
        return _coord_for(self, "gate").requeue_on_event(task, kind, banner, why, a, fp, keep_lane)

    def _back_to_todo(self, task: dict) -> bool:
        return _coord_for(self, "gate").back_to_todo(task)

    def _keep_until_tomorrow(self, task_id: str, text: str, kind: str = "start cap") -> None:
        _coord_for(self, "gate").keep_until_tomorrow(task_id, text, kind)


    def _work_digest(self, a: Attempt) -> str:
        return _coord_for(self, "life").work_digest(a)


    @staticmethod
    def _comment_gist(text: str) -> str:
        return AttemptLifecycle.comment_gist(text)

    @staticmethod
    def _loop_signature(outcome: Outcome) -> str:
        return AttemptLifecycle.loop_signature(outcome)

    def _loop_guard(self, a: Attempt, task: dict | None, outcome: Outcome, comments: list[dict],
                    end_digest: str, bounced: bool = False) -> bool:
        return _coord_for(self, "life").loop_guard(a, task, outcome, comments, end_digest, bounced)

    # The overheated session the next launch must not resume (durable across Runner restarts).


    def _note_context_overheat(self, a: Attempt, result: TurnResult) -> None:
        _coord_for(self, "life").note_context_overheat(a, result)

    def _context_overheated(self, a: Attempt) -> dict:
        return _coord_for(self, "life").context_overheated(a)


    def _start_cap(self, task: dict, cap: int, fp: dict | None = None) -> None:
        _coord_for(self, "gate").start_cap(task, cap, fp)


    def _correction_hold(self, a: Attempt, task: dict | None, why: str) -> None:
        _coord_for(self, "life").correction_hold(a, task, why)

    def _give_up(self, a: Attempt, task: dict | None, why: str, refeed: bool = False) -> None:
        _coord_for(self, "life").give_up(a, task, why, refeed)

    def _hand_up(self, a: Attempt, task: dict | None, banner: str, why: str, short: str,
                 refeed: bool = False) -> None:
        _coord_for(self, "life").hand_up(a, task, banner, why, short, refeed)

    def _refeed_gave_up(self, a: Attempt, task: dict, banner: str, why: str) -> bool:
        return _coord_for(self, "life").refeed_gave_up(a, task, banner, why)

    def _to_todo(self, a: Attempt, task: dict | None, always: bool = False, expect_assignee: str = "") -> None:
        _coord_for(self, "life").to_todo(a, task, always, expect_assignee)


    # ------------------------------------------------------------------ phases
    def heartbeat(self) -> None:
        _coord_for(self, "life").heartbeat()


    def _headless_verdict(self, a: Attempt, intent: dict, *, require_provider_ok=False) -> tuple[str, str]:
        return _coord_for(self, "life").headless_verdict(a, intent, require_provider_ok=require_provider_ok)


    def _reconcile_interactive_prompt(self, a: Attempt, *, settle_mesh_wait: bool = False) -> bool:
        return _coord_for(self, "life").reconcile_interactive_prompt(a, settle_mesh_wait=settle_mesh_wait)

    def _end_after_own_lock_stop(self, a: Attempt, intent: dict, resolution: str) -> bool:
        return _coord_for(self, "life").end_after_own_lock_stop(a, intent, resolution)


    def _own_cut(self, a: Attempt) -> str | None:
        return _coord_for(self, "life").own_cut(a)

    def _end_after_own_cut(self, a: Attempt, intent: dict, resolution: str) -> bool:
        return _coord_for(self, "life").end_after_own_cut(a, intent, resolution)


    def _delivery_recheck_request(self, request: dict) -> str:
        return _coord_for(self, "life").delivery_recheck_request(request)

    def _retire_proven_unsent_intent(self, a: Attempt) -> bool:
        return _coord_for(self, "life").retire_proven_unsent_intent(a)

    def _retire_proven_delivered_intent(self, a: Attempt) -> bool:
        return _coord_for(self, "life").retire_proven_delivered_intent(a)

    def _retire_terminal_intent(self, a: Attempt) -> bool:
        return _coord_for(self, "life").retire_terminal_intent(a)

    def _operator_resolution(self, a: Attempt) -> None:
        _coord_for(self, "life").operator_resolution(a)

    def _end_unknown(self, a: Attempt, reason: str, event: str, note: str) -> bool:
        return _coord_for(self, "life").end_unknown(a, reason, event, note)

    def _turn_gone(self, a: Attempt) -> bool:
        return _coord_for(self, "life").turn_gone(a)


    def settle_terminal_intents(self) -> None:
        _coord_for(self, "life").settle_terminal_intents()

    def settle_finished(self) -> None:
        _coord_for(self, "life").settle_finished()

    def _settle_attempt(self, a: Attempt) -> None:
        _coord_for(self, "life").settle_attempt(a)

    def _turn_ended(self, a: Attempt) -> bool:
        return _coord_for(self, "life").turn_ended(a)

    def _settles_on_its_ack(self, a: Attempt) -> bool:
        return _coord_for(self, "life").settles_on_its_ack(a)


    def _release_ended(self, fresh: bool = False) -> list[str]:
        return _coord_for(self, "life").release_ended(fresh)


    def _between_repos(self) -> None:
        _coord_for(self, "life").between_repos()

    def _between(self, step: bool = False) -> None:
        _coord_for(self, "life").between(step)


    def deliver_mentions(self) -> None:
        """An @-address to this agent on a task it does not own becomes a request card
        assigned to it: a comment there wakes only the task's own assignee, so the ask
        reached nobody. A mention on its own task needs nothing: the task's wait wakes on
        it (a registered gmail/receipt/lifecycle/recovery wait through
        ``_wake_registered_on_address``); a mention inside a sentence is a reference, not an ask.

        At-least-once from the server's unseen flag; at-most-once card per comment from
        a local mark written before the row is marked seen. Unseen rows older than the
        moment this was switched on are history and only marked seen."""
        if not self.agent_id:
            return
        mono = time.monotonic()
        if mono - self._mentions_at < MENTION_POLL_SECONDS:
            return
        self._mentions_at = mono
        ws = (self.me or {}).get("workspace_id") or ""
        if not ws:
            return
        mark_store = self._marks()
        floor = mark_store.get(MENTIONS_FLOOR)
        if not floor:
            floor = store_mod.iso(store_mod.now() - MENTION_LOOKBACK)
            mark_store.set(MENTIONS_FLOOR, floor)
        try:
            rows = self.mesh.mentions(ws)
        except MeshError as e:
            log.warning("%s: mentions: %s", self.agent.name, e)
            return
        made = 0
        for m in sorted(rows, key=lambda r: str(r.get("extracted_at") or "")):
            cid = str(m.get("comment_id") or "")
            if not cid:
                continue
            try:
                if not mark_store.is_set(MENTION_STATE, cid) and str(m.get("extracted_at") or "") >= floor:
                    if made >= MENTION_CARDS_PER_POLL:
                        break                  # the rest next poll; the server keeps them unseen
                    if self._mention(m):
                        made += 1
                    mark_store.set(MENTION_STATE, "handled", cid)
                self.mesh.mention_seen(cid)
            except Exception as e:             # one bad row never blocks the others
                fails = self._mention_fails.get(cid, 0) + 1
                self._mention_fails[cid] = fails
                log.warning("%s: mention %s on #%s (%s/%s): %s", self.agent.name, cid[:8],
                            str(m.get("task_id"))[:8], fails, MENTION_MAX_FAILS, e)
                if fails >= MENTION_MAX_FAILS:
                    mark_store.set(MENTION_STATE, "gave-up", cid)

    def _mention(self, m: dict, desk_fallback: bool = False, *, replay: bool = False) -> bool:
        """Deliver a substantive address through the desk, retaining a card fallback for real work."""
        body = str(m.get("comment_body") or "")
        slug = str(m.get("mentioned_slug") or self.agent.name).lstrip("@")
        author = str(m.get("author_id") or "")
        if author == self.agent_id or body.startswith("[runner") or not addressed(body, slug):
            return False
        tid = str(m.get("task_id") or "")
        task = self._task(tid) if tid else None
        if not task or not task.get("project_id"):
            return False
        assignee = task.get("assignee_id") or (task.get("assignee") or {}).get("id")
        if assignee == self.agent_id:
            return False
        refusal = bool(author) and author == assignee and repo_requirements.access_handoff_to(body, slug)
        if not refusal and not mention_request(body, slug):
            return False
        # The feed has no provenance. Inspect the original comment: census programs use agent keys too.
        source = next((c for c in self.mesh.comments_all(tid) if c.get("id") == m.get("comment_id")), None)
        if source is None:
            raise MeshError(0, "mention source comment is not readable")
        if replay and (source.get("body") != body or source.get("author_id") != author):
            return False
        if not refusal and automation_comment(source):
            return False
        # Only a current attempt or wait can receive the comment on this card. Past answers
        # and completed turns leave the addressee without a route for a fresh request.
        if not (refusal or desk_fallback or replay):
            if self.store.open_for_task(self.agent.name, tid):
                log.info("%s: mention on #%s already has an active attempt", self.agent.name, tid[:8])
                return False
            try:
                wait = self.mesh.active_wait(tid, self.agent_id) or {}
            except MeshError as e:
                if e.status != 403:
                    raise
                wait = {}  # Without access to the wait, use the direct delivery path.
            if wait.get("id"):
                log.info("%s: mention on #%s already has an active wait", self.agent.name, tid[:8])
                return False
        desk = getattr(self.effects, "desk", None)
        ops = (self.agent_id in set(getattr(self.cfg, "decision_request_metadata_only_recipients", None) or [])
               and (refusal or is_ops_request(body)))
        if not ops and not desk_fallback and not replay and desk is not None and desk.mention(self, task, m):
            return True
        todo = next((s["id"] for s in self.mesh.statuses(task["project_id"]) if s.get("category") == "todo"), None)
        excerpt = body if replay else body.strip()[:1500]
        who = m.get("author_name") or "someone"
        title_line = next((l for l in body.splitlines() if addressed(l, slug)), body)[:80]
        fields = {"title": f"[mention] {who}: {title_line.strip()} (#{tid[:8]})",
                  "description": (f"[runner mention-request:{m.get('comment_id')}]\n"
                                  f"{who} addressed you on task #{tid[:8]} «{task.get('title', '')}» ({tid}), "
                                  f"which is not yours.\n\nComment (verbatim):\n> "
                                  + excerpt.replace("\n", "\n> ") +
                                  f"\n\nDo what was asked and answer with a comment ON TASK #{tid[:8]} "
                                  f"(that comment reaches its owner). Do not take #{tid[:8]} unless the comment "
                                  "hands it to you. Then move this card to done."),
                  "assignee_id": self.agent_id, "assignee_type": "agent", "priority": "high",
                  "labels": list(MENTION_LABELS)}
        if ops:
            fields["title"] = fields["title"].replace("[mention]", "[access]", 1)
            fields["labels"] = list(ACCESS_LABELS)
        if todo:
            fields["status_id"] = todo
        created = self.mesh.create_task(task["project_id"], fields)
        if replay:
            self._marks().set(MENTION_REPLAY_TASK, created["id"], str(m["comment_id"]))
        log.info("%s: mention by %s on #%s → request #%s", self.agent.name, who, tid[:8],
                 str(created.get("id", ""))[:8])
        return True

    def _cap_observation(self, task_id: str) -> Attempt | None:
        return _coord_for(self, "gate").cap_observation(task_id)

    def _check_cap_event(self, a: Attempt) -> None:
        _coord_for(self, "gate").check_cap_event(a)


    def check_wakes(self) -> None:
        _coord_for(self, "wake").check_wakes()

    def _suspend_waiting(self, a: Attempt, *, requested: bool = False) -> None:
        # This pending delivery is bound to the verified restored paths. A
        # second checkpoint generation before its ACK would erase that binding.
        _coord_for(self, "ws").suspend_waiting(a, requested=requested)

    def _suspend_metadata(self, a: Attempt) -> dict:
        return _coord_for(self, "ws").suspend_metadata(a)


    def _suspend_held_ready(self, a: Attempt) -> None:
        _coord_for(self, "ws").suspend_held_ready(a)


    def _admission_drift(self, repo_name: str, *, local=False):
        return _coord_for(self, "ws").admission_drift(repo_name, local=local)


    def _admission_notice(self, a: Attempt, *, reissued: dict[str, str] | None = None) -> str:
        return _coord_for(self, "ws").admission_notice(a, reissued=reissued)

    def _maintenance_request(self, request: dict) -> dict:
        """Open a waiting lease's window, or close it while waiting or ready. Runs on the owning tick,
        the same serialization as admission, wake, suspend, capture, restore and free; the hold row is
        committed before the ready receipt, and a refusal changes no lease, WAIT or data."""
        def done(status: str, barrier: str, reason: str = '') -> dict:
            self.store.event(request['attempt'], 'maintenance_' + status, request['window'])
            self.emit('maintenance', self.store.get(request['attempt']), status=status, barrier=barrier,
                      window=request['window'], op=request['op'])
            return maintenance.receipt(request, status, barrier, reason)

        a = self.store.get(request['attempt'])
        allowed_states = ('waiting', 'ready') if request['op'] == 'finish' else ('waiting',)
        if (a is None or a.agent != self.agent.name or a.task_id != request['task']
                or a.state not in allowed_states):
            return done('rejected_identity_or_state', 'none')
        if workspace_requests.generation(a) != request['generation']:
            return done('rejected_wait_generation', 'none')
        win = maintenance.window(self.store, request['window'])
        same = bool(win and all(win[k] == request[k] for k in
                                ('agent', 'task', 'attempt', 'generation', 'pool', 'slot', 'lease')))
        try:
            if request['op'] == 'acquire':
                if win is not None:
                    # A crash between the hold and its receipt replays to the same receipt: never a second window.
                    if same:
                        return done('ready' if win['state'] == 'held' else 'rejected_window_closed',
                                    win['state'])
                    return done('rejected_duplicate_window', 'none')
                if maintenance.held(self.store, attempt=a.id, path=request['slot']):
                    return done('rejected_duplicate_window', 'held')
                if request['expires'] <= int(time.time()):
                    return done('expired', 'none')
                return self._maintenance_acquire(a, request, done)
            # finish: only the exact open window, with identity proven again
            if win is None or not same:
                return done('rejected_foreign_finish', 'held' if win and win['state'] == 'held' else 'none')
            if win['state'] == 'finished':
                return done('already_finished', 'finished')
            if request['expires'] <= int(time.time()):         # a stale queued finish never lifts the hold
                return done('expired', 'held')
            reason = self._maintenance_quiet(a, request)
            if reason:
                return done('rejected_' + reason, 'held', reason)
            self.store.db.execute("UPDATE maintenance_windows SET state='finished', closed_at=? "
                                  "WHERE window=? AND state='held'", (int(time.time()), win['window']))
            if a.state == 'waiting':
                # Run the next lane check without its normal polling delay. The lane
                # and the merge-job observer use the finished window to retry a checkpoint.
                self._last_wake_check[a.id] = -math.inf
            return done('finished', 'finished')
        except Exception:
            log.warning('maintenance request failed for attempt %s; the hold row is the journal', a.id)
            return done('failed_preserved', 'held' if maintenance.held(self.store, attempt=a.id) else 'none')

    def _maintenance_quiet(self, a: Attempt, request: dict) -> str:
        """'' when the exact lease is still ours and nothing writes, captures or restores it."""
        row = self.store.db.execute("SELECT * FROM slots WHERE path=?", (request['slot'],)).fetchone()
        slot = dict(row) if row else None
        if (slot is None or slot['pool'] != request['pool'] or slot['attempt'] != a.id
                or slot['state'] != 'leased' or request['slot'] not in a.workspaces):
            return 'lease_drift'
        if maintenance.lease_token(slot) != request['lease']:
            return 'stale_lease'
        if a.pid and adapters_base.group_alive(a.pid, a.stamp):
            return 'active_writer'
        if self.pool._checkpoint_rows(a.id):
            return 'checkpoint_in_flight'      # any journal row: capture, restore or reconcile has begun
        return ''

    def _maintenance_acquire(self, a: Attempt, request: dict, done) -> dict:
        repo_name = request['pool'].split('/', 1)[-1]
        repo = self.pool.repos.get(repo_name)
        if repo is None or request['pool'] != self.pool._pool(repo_name):
            return done('rejected_pool', 'none')
        task = self._task(a.task_id)
        if not task:
            return done('rejected_ownership', 'none')
        category = self.cats.category(task)
        if category == 'backlog':
            # The assigned lane can repair the exact local lease while the task stays frozen.
            assignee = task.get('assignee_id') or (task.get('assignee') or {}).get('id')
            owned = bool(assignee and assignee == self.agent_id)
        else:
            owned = category not in ('done', 'cancelled') and self._still_ours(task, a.mode)
        if not owned:
            return done('rejected_ownership', 'none')
        # The lock every capture, restore, lease and free of this repository takes: while it is held no
        # operation is in flight (also none that has not yet written its journal), and the hold row
        # committed under it is seen by the next one, which checks the barrier after acquiring it.
        lock = maintenance_lock(repo.base, write_policy=self._lane_write_policy)
        if not lock.acquire(blocking=False):
            return done('rejected_operation_in_flight', 'none')
        try:
            reason = self._maintenance_quiet(a, request)
            if reason:
                return done('rejected_' + reason, 'none', reason)
            self.store.db.execute(
                "INSERT INTO maintenance_windows(window,agent,task,attempt,generation,pool,slot,lease,"
                "state,opened_at) VALUES(?,?,?,?,?,?,?,?,'held',?)",
                (request['window'], request['agent'], request['task'], request['attempt'],
                 request['generation'], request['pool'], request['slot'], request['lease'], int(time.time())))
        finally:
            lock.release()
        return done('ready', 'held')

    def _runtime_rendezvous_request(self, request: dict) -> str:
        return _coord_for(self, "life").runtime_rendezvous_request(request)

    def _rendezvous_context(self, a: Attempt) -> str:
        # Correlation only. The independent host observer proves the executable,
        # profile, effective guard and credential scope against its own pins.
        return _coord_for(self, "life").rendezvous_context(a)

    def _rendezvous_fresh(self, a: Attempt, record: dict) -> bool:
        return _coord_for(self, "life").rendezvous_fresh(a, record)


    def _maintain_rendezvous(self) -> None:
        _coord_for(self, "life").maintain_rendezvous()

    def _workspace_request(self, request: dict) -> str:
        return _coord_for(self, "ws").workspace_request(request)

    def _gmail_reader(self):
        return _coord_for(self, "wake").gmail_reader()

    def _gmail_registration(self, a: Attempt, outcome: Outcome) -> dict | None:
        return _coord_for(self, "wake").gmail_registration(a, outcome)

    def _scan_gmail(self) -> None:
        _coord_for(self, "wake").scan_gmail()

    def _wake_gmail(self, a: Attempt, task: dict) -> None:
        _coord_for(self, "wake").wake_gmail(a, task)


    def _scan_recovery(self) -> None:
        _coord_for(self, "wake").scan_recovery()


    def _scan_stall(self) -> None:
        _coord_for(self, "wake").scan_stall()


    def _scan_lifecycle(self) -> None:
        _coord_for(self, "wake").scan_lifecycle()


    def _wake_queue(self, a: Attempt, task: dict) -> None:
        _coord_for(self, "wake").wake_queue(a, task)


    def _wake_satisfied_card_edge(self, a: Attempt, task: dict) -> bool:
        return _coord_for(self, "wake").wake_satisfied_card_edge(a, task)

    def _wake_prep_generation(self, a: Attempt, task: dict, comments: list[dict]) -> bool:
        return _coord_for(self, "wake").wake_prep_generation(a, task, comments)

    def _maintenance_held(self, a: Attempt) -> bool:
        """An open maintenance window closes wake, suspend, resume and admission of this attempt."""
        return maintenance.held(self.store, attempt=a.id) is not None

    def _wake_budgeted(self, a: Attempt) -> None:
        _coord_for(self, "wake").wake_budgeted(a)

    # A wait whose every check fails to read is not observed at all: after this many failures in a row
    # spanning at least this long, its owner is woken with the cause instead of parking for good.


    # ------------------------------------------------------------ Mesh wait resolution
    # The pending resolve of a Mesh wait (JSON: attempt, wait, resolution, cause, tries), per task; and the
    # id of the last wait resolved (or given up on), so the same wait is never sent twice.

    def _resolve_left_wait(self, attempt_id: str, wait_id: str, met_before: tuple[str, str] | None) -> None:
        _coord_for(self, "wake").resolve_left_wait(attempt_id, wait_id, met_before)

    def _queue_wait_resolve(self, a: Attempt, wait_id: str, resolution: str, cause: str) -> None:
        _coord_for(self, "wake").queue_wait_resolve(a, wait_id, resolution, cause)


    def _retry_wait_resolves(self) -> None:
        _coord_for(self, "wake").retry_wait_resolves()

    def _settle_wait_resolve(self, a: Attempt, wait_id: str) -> bool:
        return _coord_for(self, "wake").settle_wait_resolve(a, wait_id)


    def _wake_native(self, a: Attempt, task: dict) -> None:
        _coord_for(self, "wake").wake_native(a, task)


    def _settle_native(self, a: Attempt, task: dict) -> bool:
        return _coord_for(self, "wake").settle_native(a, task)

    def _native_rebind_request(self, request: dict) -> str:
        return _coord_for(self, "wake").native_rebind_request(request)

    def _reject_quota_time_wait(self, a: Attempt, task: dict) -> None:
        _coord_for(self, "wake").reject_quota_time_wait(a, task)


    def _wake_one(self, a: Attempt) -> None:
        _coord_for(self, "wake").wake_one(a)


    def _record_suppressed_wake(self, a: Attempt, negative: dict) -> None:
        _coord_for(self, "wake").record_suppressed_wake(a, negative)

    # ------------------------------------------------------------ merge waits
    def _merge_event(self, a: Attempt, wait: dict) -> str:
        return _coord_for(self, "merge").merge_event(a, wait)


    def _merge_result(self, a: Attempt, wait: dict, m: dict, mr: dict, result: tuple[int, str]) -> str:
        return _coord_for(self, "merge").merge_result(a, wait, m, mr, result)


    def _merge_to_lead(self, a: Attempt, wait: dict, m: dict, result: tuple[int, str]) -> str:
        return _coord_for(self, "merge").merge_to_lead(a, wait, m, result)

    def _merge_only_card(self, task: dict, req: dict, lead_id: str) -> str:
        return _coord_for(self, "merge").merge_only_card(task, req, lead_id)


    def _merge_order_hold(self, a: Attempt, m: dict) -> str | None:
        return _coord_for(self, "merge").merge_order_hold(a, m)

    def _merge_only_refusal(self, a: Attempt, wait: dict, m: dict, env: dict | None) -> str | None:
        return _coord_for(self, "merge").merge_only_refusal(a, wait, m, env)

    def _run_merge_command(self, argv: list[str], env: dict) -> tuple[int, str]:
        return _coord_for(self, "merge").run_merge_command(argv, env)

    def _wait_cycle(self, a: Attempt, wait: dict) -> str:
        return _coord_for(self, "wake").wait_cycle(a, wait)


    def _claim_cycle(self, a: Attempt, sig: str) -> bool | None:
        return _coord_for(self, "wake").claim_cycle(a, sig)


    def resume_ready(self, room: int, *, fast: bool | None = None) -> int:
        return _coord_for(self, "life").resume_ready(room, fast=fast)


    def _branch_blocked(self, a: Attempt) -> bool:
        return _coord_for(self, "ws").branch_blocked(a)


    def _resume_one(self, a: Attempt) -> None:
        _coord_for(self, "life").resume_one(a)

    def _resume_one_ordinary(self, a: Attempt, *, metadata=False) -> None:
        _coord_for(self, "life").resume_one_ordinary(a, metadata=metadata)

    def _restore_session_verdict(self, a: Attempt, paths: list[str], restored: list[dict]) -> tuple[bool, str]:
        return _coord_for(self, "ws").restore_session_verdict(a, paths, restored)

    # {"session_id", "attempt", "moves": {stale path: current path}}: what the path guard of this native
    # session refuses. Keyed by session, not attempt: an ownership return resumes the same session.
    # the same shape: the moves the next resumed turn of this attempt has not been told about yet


    def _path_guard_ready(self, a: Attempt) -> bool:
        return _coord_for(self, "ws").path_guard_ready(a)


    def _moved_marks(self, a: Attempt, paths: list[str]) -> tuple[dict[str, str], int]:
        return _coord_for(self, "ws").moved_marks(a, paths)


    def _evidence_edges(self, task_id: str, task8: str) -> str:
        return _coord_for(self, "life").evidence_edges(task_id, task8)


    def _correction_rearmed(self, task_id: str, failed_at: dt.datetime) -> bool:
        return _coord_for(self, "life").correction_rearmed(task_id, failed_at)

    def _failed_recently(self, task_id: str, failed_at: dt.datetime) -> bool:
        return _coord_for(self, "life").failed_recently(task_id, failed_at)

    def _issued_paths(self, attempt_id: str, paths: list[str]) -> list[str]:
        return _coord_for(self, "ws").issued_paths(attempt_id, paths)


    def _first_prompt(self, task: dict, mode: str, paths: list[str], changed: dict | None = None,
                      attempt_id: str = "") -> str:
        return _coord_for(self, "life").first_prompt(task, mode, paths, changed, attempt_id)

    @staticmethod
    def _git_status(path: str, *, write_policy: LaneWritePolicy | None = None) -> list[str] | None:
        return WorkspaceCoordinator.git_status(path, write_policy=write_policy)


    def _verdict_event(self, comments: list[dict], since: dt.datetime, heads, hit: list | None = None,
                       task: dict | None = None) -> str:
        return _coord_for(self, "review").verdict_event(comments, since, heads, hit, task=task)

    def _own_work(self, task_id: str, comments: list[dict]) -> tuple[Attempt, dt.datetime, dict | None] | None:
        return _coord_for(self, "review").own_work(task_id, comments)


    def _ship_since(self, task: dict, comments: list[dict], since: dt.datetime) -> bool:
        return _coord_for(self, "merge").ship_since(task, comments, since)

    def _stale_ci_baseline(self, a, wait: dict) -> str:
        return _coord_for(self, "wake").stale_ci_baseline(a, wait)

    def _jobs_wait_problem(self, a: Attempt, outcome: Outcome) -> str:
        return _coord_for(self, "wake").jobs_wait_problem(a, outcome)


    def _unattended_ci_wait(self, a: Attempt, outcome: Outcome) -> str:
        return _coord_for(self, "wake").unattended_ci_wait(a, outcome)

    def _dead_wait_text(self, a: Attempt, kind: str, target: str, ci, merged, parked: bool = False) -> str:
        return _coord_for(self, "wake").dead_wait_text(a, kind, target, ci, merged, parked=parked)


    @staticmethod
    def _foreign_change_text(head: str, card: str, target: str = "") -> str:
        return WakeDispatcher.foreign_change_text(head, card, target)

    @staticmethod
    def _dead_change_text(kind: str, target: str, sha: str, pid: int, status: str) -> str:
        return WakeDispatcher.dead_change_text(kind, target, sha, pid, status)


    def _ship_on_head(self, a: Attempt, row: dict, target: str) -> bool:
        return _coord_for(self, "merge").ship_on_head(a, row, target)


    def _card_wait_told(self, a: Attempt, outcome: Outcome) -> str:
        return _coord_for(self, "wake").card_wait_told(a, outcome)

    def _drop_sent_back_card_wait(self, a: Attempt, outcome: Outcome, why: str) -> None:
        _coord_for(self, "wake").drop_sent_back_card_wait(a, outcome, why)


    def _ci_delivered(self, task_id: str, key: str) -> str:
        return _coord_for(self, "wake").ci_delivered(task_id, key)

    def _own_declared_wait(self, task: dict) -> Outcome | None:
        return _coord_for(self, "review").own_declared_wait(task)

    def _review_event(self, task: dict, since: dt.datetime, declared: Outcome | None, comments: list[dict]) -> str:
        return _coord_for(self, "review").review_event(task, since, declared, comments)

    @staticmethod
    def _qa_infra_refusal(reason: str) -> bool:
        return ReviewCoordinator.qa_infra_refusal(reason)

    def _unstartable_hold(self, task: dict, comments: list[dict]) -> str:
        return _coord_for(self, "review").unstartable_hold(task, comments)

    @staticmethod
    def _review_state_sig(task: dict) -> str:
        return ReviewCoordinator.review_state_sig(task)

    def _review_hold(self, task: dict) -> str:
        return _coord_for(self, "review").review_hold(task)

    def _ship_merge_wait(self, task: dict, mode: str = "review") -> bool:
        return _coord_for(self, "merge").ship_merge_wait(task, mode=mode)

    def _ship_due_pass(self) -> None:
        _coord_for(self, "merge").ship_due_pass()

    def _ship_due_one(self, tid: str, task: dict | None = None) -> bool:
        return _coord_for(self, "merge").ship_due_one(tid, task=task)

    def _ship_handed_back(self, a: Attempt) -> None:
        _coord_for(self, "merge").ship_handed_back(a)


    def _own_wait_pending(self, declared: Outcome | None, worked: dt.datetime) -> bool:
        return _coord_for(self, "review").own_wait_pending(declared, worked)

    def _review_gate_refused(self, task: dict, reason: str) -> None:
        _coord_for(self, "review").review_gate_refused(task, reason)


    def _with_override_marks(self, adapter, argv: list[str], task_id: str, harness: str) -> list[str]:
        return _coord_for(self, "life").with_override_marks(adapter, argv, task_id, harness)

    def _effort_choice(self, a: Attempt, comments: list[dict]) -> "effort_policy.Choice | None":
        return _coord_for(self, "life").effort_choice(a, comments)


    def _card_verdict(self, comments: list[dict]) -> str:
        """The newest review verdict on the card ('SHIP', 'DO-NOT-SHIP' or ''), read as the review gate
        reads one: another author's verdict line, the lane's own only as a plain verdict line, never a
        request that lists both verdicts. No commit is required: a rejection of any head is current
        until a newer verdict outranks it."""
        return _coord_for(self, "review").card_verdict(comments)


    def _quota_admission_required(self, a: Attempt | None) -> bool:
        return _coord_for(self, "gate").quota_admission_required(a)

    def _hook_env(self, task_id: str, mode: str, phase: str, attempt: Attempt | None = None,
                  gate: dict | None = None, attestation: dict[str, str] | None = None) -> dict:
        return _coord_for(self, "gate").hook_env(task_id, mode, phase, attempt, gate, attestation)


    def _probe_adapter(self, harness: str):
        return _coord_for(self, "gate").probe_adapter(harness)

    def _capture_launch(self, task_id: str, attempt: Attempt | None) -> launch_probe.Observation | None:
        return _coord_for(self, "gate").capture_launch(task_id, attempt)

    def _launch_hold_reason(self, obs: launch_probe.Observation) -> str:
        return _coord_for(self, "gate").launch_hold_reason(obs)

    def _run_hook(self, argv: list[str], env: dict, timeout: int, *, pass_fds=()) -> tuple[int, str, str]:
        return _coord_for(self, "gate").run_hook(argv, env, timeout, pass_fds=pass_fds)

    @staticmethod
    def _kv(text: str) -> dict:
        return GateCoordinator.kv(text)

    @staticmethod
    def _neurohub_reservation(a: Attempt, gate: dict) -> tuple | None:
        return GateCoordinator.neurohub_reservation(a, gate)

    def _gate(self, phase: str, task_id: str, mode: str, attempt: Attempt | None = None,
              gate: dict | None = None, *, require_capacity: bool = False) -> tuple[str, dict]:
        return _coord_for(self, "gate").gate(phase, task_id, mode, attempt, gate, require_capacity=require_capacity)

    def _note_route_hold(self, reason: str, at: dt.datetime | None = None) -> bool:
        return _coord_for(self, "gate").note_route_hold(reason, at)

    def _turn_end(self, task_id: str, mode: str, attempt: Attempt | None, gate: dict, outcome: str,
                  *, require_confirmation: bool = False, attestation: dict[str, str] | None = None) -> bool:
        return _coord_for(self, "gate").turn_end(task_id, mode, attempt, gate, outcome, require_confirmation=require_confirmation, attestation=attestation)

    def _remember_gate(self, a: Attempt, gate: dict) -> None:
        _coord_for(self, "gate").remember_gate(a, gate)

    def _gate_of(self, a: Attempt) -> dict:
        return _coord_for(self, "gate").gate_of(a)

    def _log_hold(self, kind: str, task8: str, reason: str, episode: str = "") -> None:
        _coord_for(self, "gate").log_hold(kind, task8, reason, episode)

    def _clear_hold_log(self, task8: str, *episodes: str) -> None:
        _coord_for(self, "gate").clear_hold_log(task8, *episodes)

    def _release_gate(self, a: Attempt, outcome: str) -> None:
        _coord_for(self, "gate").release_gate(a, outcome)

    def _pending_releases(self, task_id: str, agent: str | None = None) -> list[dict]:
        return _coord_for(self, "gate").pending_releases(task_id, agent)

    def _save_pending(self, task_id: str, items: list[dict]) -> None:
        _coord_for(self, "gate").save_pending(task_id, items)

    def _put_pending(self, task_id: str, entry: dict) -> None:
        _coord_for(self, "gate").put_pending(task_id, entry)

    def _drop_pending(self, task_id: str, res: str) -> None:
        _coord_for(self, "gate").drop_pending(task_id, res)


    def _escalate_gate_release(self, task_id: str, pend: dict, tries: int, at: dt.datetime) -> None:
        _coord_for(self, "gate").escalate_gate_release(task_id, pend, tries, at)


    def retry_gate_releases(self) -> None:
        _coord_for(self, "gate").retry_gate_releases()

    def release_stale_gates(self) -> None:
        _coord_for(self, "gate").release_stale_gates()

    def _local_writer(self, task_id: str) -> str:
        return _coord_for(self, "gate").local_writer(task_id)


    def _current_adapter_profile(self, harness: str) -> str:
        return _coord_for(self, "gate").current_adapter_profile(harness)

    def _base_adapter_profile(self, harness: str) -> str:
        return _coord_for(self, "gate").base_adapter_profile(harness)

    def _clear_pool_gate_hold(self, pool_ref: str, *, keep_streak: bool = False) -> None:
        _coord_for(self, "gate").clear_pool_gate_hold(pool_ref, keep_streak=keep_streak)

    def _clear_pool_gate_hold_for_admit(self, task_id: str, gate: dict) -> None:
        _coord_for(self, "gate").clear_pool_gate_hold_for_admit(task_id, gate)


    def _clear_agent_gate_hold(self) -> None:
        _coord_for(self, "gate").clear_agent_gate_hold()


    def invalidate_capacity_holds(self, why: str) -> bool:
        return _coord_for(self, "gate").invalidate_capacity_holds(why)

    def _route_event(self) -> None:
        _coord_for(self, "gate").route_event()

    def _gate_implementation(self) -> str | None:
        return _coord_for(self, "gate").gate_implementation()

    def _gate_event(self, task: dict) -> None:
        _coord_for(self, "gate").gate_event(task)

    def hold_reason(self, task: dict, mode: str, log_change: bool = True) -> str:
        return _coord_for(self, "gate").hold_reason(task, mode, log_change)

    def _assignment_scope_reason(self, task: dict, mode: str, publish: bool = False) -> str:
        return _coord_for(self, "gate").assignment_scope_reason(task, mode, publish)

    def _hold_reason(self, task: dict, mode: str, reconcile: bool = False) -> str:
        return _coord_for(self, "gate")._hold_reason(task, mode, reconcile)


    def _prep_cleared(self, task: dict, edges: list[dict]) -> bool:
        return _coord_for(self, "gate").prep_cleared(task, edges)


    def _feed(self, cats: tuple[str, ...]) -> dict[str, list[dict]]:
        """The agent's tasks per category from ONE request (``status_category=a,b,c``) instead of
        one per category: 66 agents polling three times each kept Mesh's database busy. An API
        that does not take a list (HTTP 400), or a status that cannot be classified, falls back
        to the request per category; any other error (429, 5xx) propagates, a retry storm would
        add load while Mesh is already failing."""
        try:
            tasks = self.mesh.my_tasks(",".join(cats))
        except MeshError as e:
            if e.status != 400:
                raise
            return {c: self.mesh.my_tasks(c) for c in cats}
        got = {c: [] for c in cats}
        for t in tasks:
            try:
                cat = self.cats.category(t)
            except MeshError as e:
                if e.status not in (403, 404):
                    raise
                cat = ""
            if cat not in got:               # unknown status: dropping it would hide a task
                return {c: self.mesh.my_tasks(c) for c in cats}
            got[cat].append(t)
        return got

    def candidates(self) -> list[dict]:
        held = {a.task_id for a in self.store.by_state(self.agent.name, ACTIVE + ("waiting", "ready"))}
        reviews = []
        feed = self._feed(("review", "in_progress", "todo") if self.agent.feed_review else ("in_progress", "todo"))
        if self.agent.feed_review:
            reviews = [dict(t, _mode="review") for t in self._roots_first(order(feed["review"])) if t.get("id") not in held]
        work = []
        for cat in ("in_progress", "todo"):
            work += [t for t in feed[cat] if t.get("id") not in held]
        out = self._roots_before_reviews(reviews, [dict(t, _mode="work") for t in self._work_order(work)])
        out = self._source_review_candidates(held) + out
        for task in out:
            if task.get("human_gate") and task.get("_mode") == "work":
                did = self._gate_decision_for(task)
                if did:
                    task["_gate_decision"] = did
            self._gate_event(task)
        mine = {tid for tid in held | {t.get("id") for t in out} if tid}
        self.owners.replace_for(self.agent.name, mine)   # Mesh events name a task; this says whose it is
        return out

    def queued_candidates(self) -> list[dict]:
        """Only live queue passes may write. Planning and resume lookups use the read-only feed."""
        tasks = self.candidates()
        return self.queue_cleanup.filter(self, tasks) if self.cfg.mesh_effects else tasks

    def _source_review_candidates(self, held: set[str]) -> list[dict]:
        return _coord_for(self, "review").source_review_candidates(held)

    def _work_order(self, work: list[dict]) -> list[dict]:
        """Priority order, with decision requests addressed to this agent first (an answer frees
        the asking card) and tasks that wait for new input after a cap last (they hold no slot and
        must not stand in front of ready work)."""
        ordered = order(work)
        waiting = set(self._marks().marked_tasks(runner_env.CAP_WAIT_MARK))

        def rank(t: dict) -> int:
            if t.get("id") in waiting:
                return 2
            return 0 if DECISION_REQUEST_LABEL in (t.get("labels") or []) else 1
        ranked = sorted(ordered, key=rank)           # stable: priority order kept within a rank
        ordinary = self._roots_first([t for t in ranked if rank(t) == 1])
        if ordinary:
            refill = iter(ordinary)
            ranked = [next(refill) if rank(t) == 1 else t for t in ranked]
        argv = getattr(self.agent, "queue_order_command", None)
        if not argv:
            return ranked                            # off: no subprocess, the order above byte for byte
        ordinary = [t for t in ranked if rank(t) == 1]
        if len(ordinary) < 2:
            return ranked
        if getattr(self, "_queue_order", None) is None:
            self._queue_order = queue_order.QueueOrder(
                self.agent.name, argv, self.agent.queue_order_timeout_seconds,
                self.agent.queue_order_cache_seconds)
        # The helper orders equal-weight work; it cannot undo the wait-root priority.
        chosen = self._roots_first(self._queue_order.apply(ordinary))
        fair_ids = self._queue_order.applied_fair_ids
        observed = iter(dict(t, _queue_order_fairness=None if fair_ids is None else t["id"] in fair_ids)
                        for t in chosen)
        # decision requests stay first, CAP_WAIT last: only the ordinary slots are refilled
        return [next(observed) if rank(t) == 1 else t for t in ranked]

    def _ramp_weight(self, task_id: str, resuming: bool = False) -> int:
        """Waiting cards behind ``task_id`` when it is a root this lane would start or resume now
        (``RootRadar.startable_for``); 0 without a radar. The host ramp orders its slots by it.
        ``resuming``: the lane's own attempt on it is ready. The radar recounts every
        ``REFRESH_SECONDS``, so an attempt woken since its last pass is still the root it saw waiting
        (on a pipeline, a merge request, a card): it weighs what the radar counted behind it then."""
        radar = getattr(self, "roots", None)
        if radar is None or not task_id:
            return 0
        weight = radar.startable_for(self.agent.name).get(task_id, 0)
        if resuming:
            weight = max(weight, radar.behind(task_id))
        return weight

    def _ready_root_claims(self, a: Attempt) -> bool:
        """A ready root claims a ramp slot only while its resume could take it: the card is still this
        attempt's and no person holds it. A card with ``human_gate`` is refused by the start gate, and a
        slot kept for it went to nobody for ``claim_seconds``, twice in one ramp. One card read;
        a card that cannot be read claims nothing, like an unread chain end of the radar."""
        try:
            t = self._task(a.task_id)
            return bool(t) and not t.get("human_gate") and self._still_ours(t, a.mode)
        except MeshError as e:
            log.debug("%s: ramp claim: #%s unread, not claimed: %s", self.agent.name, a.task8, e)
            return False

    def _claim_ramp(self, room: int) -> None:
        """While the host holds or ramps up, tell the shared ramp which wait roots this lane would
        start now (``StartRamp.claim``), so the next slot goes to the heaviest root on the host, not to
        the lane that asks first. Only a root the lane would really take claims: one its own start or
        resume path would refuse (no room, paused, a full disk or worktree pool, a branch or maintenance
        hold, or any ``hold_reason`` such as dependencies) claims nothing, so it never keeps a slot from
        another lane. The ramp also drops a claim that is not renewed or not taken.

        A ready attempt claims with ``_ramp_weight(resuming=True)``: also a root the radar's last pass
        saw waiting, woken since. Its card is read first: one with ``human_gate`` claims
        nothing (``_ready_root_claims``)."""
        ramp, radar = self.ramp, getattr(self, "roots", None)
        if radar is None or not ramp.claiming():
            return
        claims: dict[str, int] = {}
        if (room > 0 and not self.paused() and time.monotonic() >= self._starts_paused_until
                and not self._outage_paused() and not self.pool.disk_hold()):
            mine = radar.startable_for(self.agent.name)
            limits = work_slots.Limits.for_lane(self)
            mono = time.monotonic()
            ready = {a.task_id: a for a in self.store.by_state(self.agent.name, ("ready",))}
            busy = {a.task_id for a in self.store.by_state(self.agent.name, ACTIVE + ("waiting",))}
            for task_id, a in ready.items():
                weight = self._ramp_weight(task_id, resuming=True)
                if (weight <= 0
                        or not limits.allows(room, a.work_class)
                        or mono < max(self._quarantine.get((a.id, "resume"), 0), self._resume_hold_until(a))
                        or self._branch_blocked(a) or self._maintenance_held(a)
                        or not self._ready_root_claims(a)):
                    continue
                claims[task_id] = weight
            fresh = [tid for tid in mine if tid not in ready and tid not in busy]
            feed: dict[str, dict] = {}
            if fresh:
                try:                                   # what start_new would see: its feed and its holds
                    feed = {t.get("id"): t for t in self.candidates()}
                except MeshError as e:
                    log.warning("%s: ramp claim: feed unread, no new start claimed: %s", self.agent.name, e)
            pool_full = bool(fresh) and any(self.pool.full(r.name) for r in self.lane_repos)
            for task_id in fresh:
                t = feed.get(task_id)
                mode = (t or {}).get("_mode", "work")
                if (t is None or (t.get("human_gate") and mode != source_review.MODE)
                        or not limits.allows(room, work_slots.for_task(self, t, mode))
                        or (pool_full and mode != source_review.MODE and not self._workspace_candidate_fits(t, mode))
                        or self.hold_reason(t, mode, log_change=False)):
                    continue
                claims[task_id] = mine[task_id]
        ramp.claim(self.agent.name, claims)

    def _root_weight(self, t: dict) -> int:
        radar = getattr(self, "roots", None)
        if radar is None or t.get("human_gate"):
            return 0
        return radar.weight(t.get("id") or "")

    def _roots_before_reviews(self, reviews: list[dict], work: list[dict]) -> list[dict]:
        """Reviews, then work (``_work_order``). A ready wait root of this lane goes in front of
        all of them, the heaviest first (a review first within equal weight): it holds more
        waiting cards than anything else the lane would start. Without a root the order is
        unchanged; a card waiting for new input after a cap and a gated card never move."""
        both = reviews + work
        roots = [t for t in both if self._root_weight(t) > 0]
        if not roots:
            return both                                  # no radar or no root: nothing read, nothing moved
        waiting = set(self._marks().marked_tasks(runner_env.CAP_WAIT_MARK))
        roots = [t for t in roots if t.get("id") not in waiting]
        if not roots:
            return both
        roots.sort(key=lambda t: -self._root_weight(t))      # stable within equal weights
        moved = {id(t) for t in roots}
        return roots + [t for t in both if id(t) not in moved]

    def _roots_first(self, tasks: list[dict]) -> list[dict]:
        """Wait roots of this lane first, the card with the most waiting cards behind it first
        (``wait_roots``); the rest keep their order. A card with a human gate is never moved."""
        radar = getattr(self, "roots", None)
        if radar is None or len(tasks) < 2:
            return tasks
        weight = {t.get("id"): (0 if t.get("human_gate") else radar.weight(t.get("id") or "")) for t in tasks}
        if not any(weight.values()):
            return tasks
        out = sorted(tasks, key=lambda t: -weight[t.get("id")])      # stable within equal weights
        first = out[0].get("id") or ""
        if first != (tasks[0].get("id") or "") and first != getattr(self, "_roots_logged", ""):
            self._roots_logged = first
            log.info("%s: wait root #%s first (%d waiting behind it)", self.agent.name, first[:8], weight[first])
        return out

    def host_hold(self) -> bool:
        """The host is short of memory or overloaded. Both gates are asked, so each logs its own edge."""
        short = self.memgate.check()
        loaded = self.loadgate.check()
        return bool(short or loaded)

    def start_new(self, room: int, *, resume_ordinary: bool = False) -> int:
        return start_queue.start_new(self, room, resume_ordinary=resume_ordinary)

    def _break_review_streaks(self) -> None:
        """A hold of the whole runner (quota pause, memory, full worktree pool) means the start gate was
        not asked this tick: refusals on either side of it are not consecutive, so the streaks start over."""
        _coord_for(self, "review").break_review_streaks()

    def _pool_full(self) -> bool:
        return _coord_for(self, "ws").pool_full()


    def _start_one(self, task: dict, *, overflow_retry: bool = False,
                   recovery_permission: dict | None = None) -> bool:
        return _coord_for(self, "life").start_one(task, overflow_retry=overflow_retry, recovery_permission=recovery_permission)


    def _start_mark(self, name: str) -> None:
        _coord_for(self, "life").start_mark(name)


    def _start_attempt(self, task: dict, mode: str, a: Attempt, backoff: float,
                       *, recovery: dict | None = None, ops: dict | None = None) -> bool:
        return _coord_for(self, "life").start_attempt(task, mode, a, backoff, recovery=recovery, ops=ops)


    def _repo_preflight_refused(self, a: Attempt, task: dict, backoff: float, resume: bool = False, *,
                                links: list[dict] | None = None, checked_out: bool = False) -> bool:
        return _coord_for(self, "ws").repo_preflight_refused(a, task, backoff, resume, links=links, checked_out=checked_out)


    def _repo_preflight_key(self, verdict) -> str:
        return _coord_for(self, "ws").repo_preflight_key(verdict)

    def _repo_preflight_note(self, task_id: str, verdict) -> None:
        _coord_for(self, "ws").repo_preflight_note(task_id, verdict)


    def _remember_children(self, task: dict) -> None:
        try:
            kids = [k for k in self.mesh.subtasks(task["id"]) if self.cats.category(k) in OPEN_CHILD]
            self._marks().set(
                runner_env.CHILDREN_MARK,
                ",".join(sorted(f"{k['id'][:8]}:{k.get('status_id')}" for k in kids)),
                task["id"],
            )
        except MeshError:
            pass

    def _mark_in_progress(self, task: dict) -> None:
        if self.cats.category(task) != "todo":
            return
        try:
            target = next((s for s in self.mesh.statuses(task["project_id"]) if s.get("category") == "in_progress"),
                          None)
            if target:
                self.mesh.move(task["id"], target["id"])
        except MeshError as e:
            log.warning("%s: move #%s: %s", self.agent.name, task["id"][:8], e)

    def recheck_slots(self) -> None:
        _coord_for(self, "ws").recheck_slots()


    def free_dead_slots(self) -> list[str]:
        return _coord_for(self, "ws").free_dead_slots()


    def retire_ownership_snapshots(self) -> list[str]:
        return _coord_for(self, "ws").retire_ownership_snapshots()

    # ------------------------------------------------------------------ tick
    def refresh_me(self) -> bool:
        """Return whether this read supplied a fresh profile."""
        try:
            fresh = self.mesh.me()
            profile = fresh.get("agent", fresh)
            if self._admitted_actor and profile.get("id") != self._admitted_actor:
                raise lane_transfer.Refused("admission_actor_mismatch")
            self.me = profile
            self.effects.agent_id = self.agent_id
        except MeshError:
            if not self.me:
                raise
            return False                         # outage: the last valid repository access stands
        # first action of every tick, before resume_ready/start_new: a changed grant applies now
        if self.access.observe(self.me):
            self._apply_access()
        return True

    def _sync_profile_cap(self) -> None:
        # Compare once per config, never on a cached read.
        self._cap_sync_pending = False
        cap = self.agent.max_parallel
        if self.me.get("max_concurrent_tasks") == cap:
            return
        if not self.agent_id:
            log.warning("%s: cannot publish max_concurrent_tasks: missing agent id in /agents/me", self.agent.name)
            return
        try:
            self.mesh.request("PUT", f"/agents/{self.agent_id}/profile", {"max_concurrent_tasks": cap}, retry=False)
        except (MeshError, OSError, HTTPException) as exc:
            reason = f"HTTP {exc.status}" if isinstance(exc, MeshError) and exc.status else type(exc).__name__
            log.warning("%s: could not publish max_concurrent_tasks=%d to Mesh (%s)", self.agent.name, cap, reason)
        else:
            self.me["max_concurrent_tasks"] = cap

    @property
    def lane_repos(self) -> list:
        """RepoSpecs this lane may lease now. Legacy (no explicit Mesh state yet): the config's
        agents.repos, live. Mesh: host-inventory entries whose canonical project Mesh allows."""
        return self.access.lane_repos(self.agent.repos, self.cfg.host_repositories)

    def _attempt_repos(self, a: Attempt) -> list:
        return _coord_for(self, "ws").attempt_repos(a)

    def _apply_access(self) -> None:
        _coord_for(self, "ws").apply_access()

    def keep_chat(self) -> None:
        """The agent's standing chat session (a bridge types into it), once a minute."""
        if self.chat is None or time.monotonic() < self._chat_due:
            return
        self._chat_due = time.monotonic() + CHAT_CHECK_SECONDS

        def env_of():
            # the chat routes by its own command's harness; nothing shared (adapter, agent.env, pool.env)
            # is written: a card turn's route stays what the card set
            # the command is told which harnesses the chat can run (home first): a lane whose cards go to
            # agy/kimi still gets a chat env for one of them
            supported = [self._chat_harness, *(h for h in self._chat_commands if h != self._chat_harness)]
            raw = self._read_env(chat_harnesses=supported, reason="chat-check")
            # the raw answer is checked before _route_env: that one folds a harness outside alt_adapters
            # into the base harness, which would start the home command with another harness's env
            asked = raw.get(HARNESS_VAR, "") or self.agent.harness
            env, harness, profile = self._route_env(raw)
            env = runner_env.session_env(env)
            command = self._chat_commands.get(harness)
            if command is None or asked not in supported or harness != asked:
                return env, None, None        # routed to a harness this session cannot run: held, no foreign env
            marks = {"MESH_RUNNER_PROFILE": str(profile or "")}
            if harness != self._chat_harness:  # an alt-harness session differs from the home one by its digest
                marks["MESH_RUNNER_CHAT_HARNESS"] = harness
            return env, env_digest({**env, **marks}), command
        try:
            reason, _ = self._gate("transport", "", "chat")
            if reason:
                self._chat_hold = "transport: " + reason
                self._note_chat_hold()
                return                              # leave any existing pane and retry budget untouched
            self.chat.check(env_of)
        except (RuntimeError, OSError, subprocess.SubprocessError) as e:
            self._chat_error = f"chat session check failed: {type(e).__name__}: {str(e)[:160]}"
            log.warning("%s: %s", self.agent.name, self._chat_error)
            self._note_chat_hold()
            return
        self._chat_error = self.chat.error
        self._chat_hold = ("restart pending since "
                           + time.strftime("%Y-%m-%d %H:%M", time.localtime(self.chat.held_since))
                           + (" (no chat command for the routed harness)" if self.chat.hold_kind == "route" else "")
                           if self.chat.held_since else "")
        self._note_chat_hold()

    def _note_chat_hold(self) -> bool:
        """One operator alert per hold episode once the standing chat has waited HOLD_ALERT_SECONDS for its
        restart (counted from the episode's start, kept across runner restarts). True when this call signalled."""
        held = self.chat.held_since if self.chat is not None else None
        if not held or not self.chat.hold_overdue():
            return False
        at = dt.datetime.fromtimestamp(self.chat.clock(), dt.timezone.utc)
        since = store_mod.iso(dt.datetime.fromtimestamp(held, dt.timezone.utc))
        minutes = int((self.chat.clock() - held) // 60)
        why = ("routed to a harness without a chat command" if self.chat.hold_kind == "route"
               else "a restart waits for an idle moment that does not come")
        text = (f"[mesh-runner] Lane {self.agent.name}: standing chat session {self.chat.spec.session} has been "
                f"held for {minutes} min ({why}). Held since {since}; the chat may be unanswered.")
        return operator_alert.signal(self.store, "chat_hold:" + self.agent.name, since, text, self.emit,
                                     now=at, repeat_hours=math.inf, incident="chat_hold",
                                     lane=self.agent.name, reason=why)

    def tick(self) -> dict:
        try:
            runner_estop.checkpoint(self)
            if getattr(self, "tokenledger", None):
                self.tokenledger.tick()
            with workspace_execution_policy(getattr(self, "_lane_write_policy", None)):
                return self._tick()
        except runner_estop.Engaged:
            return self.status()

    def _tick(self) -> dict:
        self._coord("gate").check_lane_admission()
        # progress.step names each phase: a lane bound by the runner republishes its row from
        # inside a long phase, and a slow tick is logged with the phases that took its time
        self._settle_armed = False                 # the mid-tick passes wait for this tick's settle step
        progress.step("refresh")
        if self.refresh_me() and self._cap_sync_pending:
            self._sync_profile_cap()
        progress.ready()          # the cap is known: a lane without a row of its own publishes one now
        source_review.manifest_review.advertise(self)
        prechange_handoff.reconcile(self)
        self.heartbeat()
        progress.step("releases")
        self.retry_releases()
        self.retry_gate_releases()
        self.release_stale_gates()
        delivery_requests.consume(self.cfg.state_dir, self.agent.name, self._delivery_recheck_request)
        workspace_requests.consume(self.cfg.state_dir, self.agent.name,
            lambda request: unsent_owner_pause.handle(self, request),
            unsent_owner_pause.SPOOL, unsent_owner_pause.validate)
        self._step("settle")
        self._maintain_rendezvous()
        self.settle_finished()
        self.reap_interactive()
        self._step("wakes")
        self.check_wakes()
        self._step("requests")
        workspace_requests.consume(self.cfg.state_dir, self.agent.name, self._runtime_rendezvous_request,
            spool=rendezvous_requests.SPOOL, check=rendezvous_requests.validate)
        if self.cfg.workspace_readiness_v1:
            workspace_readiness.consume(self)
        workspace_requests.consume(self.cfg.state_dir, self.agent.name, self._native_rebind_request,
            spool=native_result_rebind.SPOOL, check=native_result_rebind.validate)
        workspace_requests.consume(self.cfg.state_dir, self.agent.name, self._workspace_request)
        repo_admission.consume(self.cfg.state_dir, self.agent.name, self._coord("ws").repo_admission_request)
        local_canon.consume(self)
        maintenance.consume(self.cfg.state_dir, self.agent.name, self._maintenance_request)
        self._step("mentions")
        mention_replay.consume(self)
        self.deliver_mentions()
        # Drain the old adapter without admitting another turn on it.
        draining = self._config_reload_draining or self._restart_drain is not None
        room = 0 if draining else self.cap() - self.store.active_count(self.agent.name)
        self._claim_ramp(room)
        self._step("resume")
        prioritize = work_slots.prioritize_fast(self)
        room = self.resume_ready(room, fast=True) if prioritize else self.resume_ready(room)
        self._step("start")
        if prioritize:
            self.start_new(room, resume_ordinary=True)
        else:
            self.start_new(room)
        self._step("slots")
        self.recheck_slots()
        self._step("publish")
        attempts = [a for a in self.store.by_state(self.agent.name, ACTIVE + ("waiting", "ready"))
                    if a.mode != source_review.MODE]
        for a in attempts:
            self.effects.taken(a.task_id)
        self.effects.publish(attempts, holds=self._resume_holds(attempts))
        self.publish_skips()
        self._step("chat")
        self.keep_chat()                           # last: it may wait on the env command and tmux
        return self.status()

    def _step(self, name: str) -> None:
        """The next phase of the tick. A turn that ended since the settle step gives its reservation
        back first (``_release_ended_pass``), and a card handed back with a reviewer's SHIP since the
        last step gets its merge wait (``_ship_due_pass``): a step of a busy lane takes up to minutes."""
        runner_estop.checkpoint(self)
        self._between(step=True)
        progress.step(name)

    def publish_skips(self) -> None:
        """Show on each task the agent does not run why it waits (feeder parity):
        the hold reason, or its place in the queue when only capacity holds it."""
        if not self.cfg.mesh_effects or time.monotonic() < self._skips_due:
            return
        self._skips_due = time.monotonic() + SKIP_EVERY.total_seconds()
        try:
            tasks = [t for t in self.queued_candidates() if t.get("_mode") != source_review.MODE]
        except MeshError as e:
            log.warning("%s: skip states: %s", self.agent.name, e)
            return
        self._queue_seen = (len(tasks), store_mod.iso())     # board services read how much work waits
        paused = self.paused()
        self._review_assignment_waits = {
            t["id"]: self._review_assignment_waits[t["id"]]
            for t in tasks if t.get("_mode") == "review" and t["id"] in self._review_assignment_waits
        }
        states, keep, queued = {}, set(), 0
        # bounded: the first SKIP_EVALUATE in feed order are evaluated (each may read
        # dependencies/comments); the rest keep whatever they last showed
        for i, t in enumerate(tasks):
            if i >= SKIP_EVALUATE:
                keep.add(t["id"])
                continue
            self._between()
            if t["id"] in self._ship_declared:
                keep.add(t["id"])               # parked on its merge wait in this tick: the row is stale
                continue
            mode = t.get("_mode", "work")
            if fresh := self._review_assignment_waits.get(t["id"]):
                # Preserve the detail seen at admission while the list still lags.
                feed_at = parse_time(t.get("updated_at"))
                detail_at = parse_time(fresh.get("updated_at"))
                if feed_at is not None and detail_at is not None and feed_at > detail_at:
                    self._review_assignment_waits.pop(t["id"])
                else:
                    t = fresh
            if self._coord("review").awaits_reviewer(t, mode):
                states[t["id"]] = {**skip_state(REVIEW_ASSIGNMENT_REASON, self.agent.name),
                                   SKIP_REVISION: t.get("updated_at") or ""}
                continue
            reason = "paused" if paused else self.hold_reason(t, mode)
            if not reason:
                queued += 1
                states[t["id"]] = {"kind": "queued", "lane": self.agent.name, "ref": f"position:{queued}"}
                continue
            s = skip_state(reason, self.agent.name)
            if s:
                states[t["id"]] = s
            elif reason.startswith("dependencies unreadable"):
                keep.add(t["id"])               # a read error: do not clear what it showed
        self.effects.publish_skips(states, keep)

    def plan(self) -> dict:
        """Dry run: what the next tick would do with each of the agent's tasks.
        Reads only; never checks out, leases or spawns."""
        self.refresh_me()
        held = {a.task_id: a.state for a in self.store.by_state(self.agent.name, ACTIVE + ("waiting", "ready"))}
        active = self.store.active_count(self.agent.name)
        rows = []
        feed = self._feed(("review", "in_progress", "todo") if self.agent.feed_review else ("in_progress", "todo"))
        tasks = ([dict(t, _mode="review") for t in feed["review"]] if self.agent.feed_review else [])
        for cat in ("in_progress", "todo"):
            tasks += [dict(t, _mode="work") for t in feed[cat]]
        tasks = self._source_review_candidates(set(held)) + tasks
        for t in tasks:
            reason = held.get(t["id"]) and f"attempt {held[t['id']]}"
            reason = reason or self.hold_reason(t, t["_mode"], log_change=False)
            rows.append({"task": t["id"][:8], "mode": t["_mode"], "priority": t.get("priority"),
                         "title": (t.get("title") or "")[:70],
                         "decision": f"skip: {reason}" if reason else "eligible"})
        eligible = [t for t, row in zip(tasks, rows) if row["decision"] == "eligible"]
        if work_slots.prioritize_fast(self):
            eligible.sort(key=lambda t: work_slots.for_task(self, t) != "fast")
        limits = work_slots.Limits.for_lane(self)
        room = self.cap() - active
        would_start = 0
        for task in eligible:
            kind = work_slots.for_task(self, task)
            if limits.allows(room, kind):
                limits.started(kind)
                room -= 1
                would_start += 1
        return {"agent": self.agent.name, "agent_id": self.agent_id, "cap": self.cap(), "active": active,
                "auth_holds": auth.status(self.store),
                "disk_hold": self.pool.disk_hold(),
                "memory_hold": self.memgate.describe() if self.memgate.check() else "",
                "load_hold": self.loadgate.describe() if self.loadgate.check() else "",
                "would_start": would_start, "tasks": rows}

    def _own_profiles(self, store: Store | None = None) -> set[str]:
        """The logins this lane uses now: those it launched in the last OWN_PROFILE_DAYS and
        the one any of its attempts is held on. A hold of a login no lane launches any more
        (a retired personal login) is shown nowhere: not on live lanes and not in the runner-wide
        status.json list. It stays stored and comes back the moment a lane launches that login.

        ``store`` is the connection of the calling thread. A sqlite connection belongs to one
        thread: the lane's own ``self.store`` is read only from the lane's thread; the runner's
        status loop passes its own store. Two threads iterating one connection get rows reset
        under them (an empty row, "not enough values to unpack", or garbage text)."""
        store = store or self.store
        cutoff = store_mod.iso(store_mod.now() - dt.timedelta(days=OWN_PROFILE_DAYS))
        own = set()
        for (value,) in store.db.execute(
                "SELECT value FROM marks WHERE agent=? AND key='auth_launch' AND at>=?", (self.agent.name, cutoff)):
            try:
                profile = json.loads(value).get("profile") if value else ""
            except (ValueError, AttributeError):
                continue
            if isinstance(profile, str) and auth.PROFILE.fullmatch(profile):
                own.add(profile)
        for a in store.by_state(self.agent.name, ("ready",)):
            note = a.note or ""
            if note.startswith("authentication held for profile "):
                own.add(note.removeprefix("authentication held for profile ").strip())
        return own

    def status(self) -> dict:
        rows = self.store.by_state(self.agent.name, ACTIVE + ("waiting", "ready"))
        waiting = [a for a in rows if a.state == "waiting"]
        temperatures = self._coord("wake").wait_temperatures(waiting)
        cold = sum(temp == "cold" for temp in temperatures.values())
        out = {"agent": self.agent.name, "cap": self.cap(), **self.pause_status(),
               "waiting_counts": {"hot": len(waiting) - cold, "cold": cold, "total": len(waiting)},
               "launch_mode": self.launch_mode,
               "repository_access": {**self.access.describe(),
                                     "lane_repos": sorted(r.name for r in self.lane_repos)},
               "auth_holds": auth.status(self.store, profiles=self._own_profiles()),
               "harness_holds": harness_hold.status(self.store),
               "start_holds": start_hold.status(self.store),
               "slots_by_class": work_slots.breakdown((a.work_class for a in rows if a.state in ACTIVE),
                                                      work_slots.reserve(self)),
               "attempts": [{"task": a.task8, "task_id": a.task_id, "state": a.state, "title": a.title[:60],
                             "work_class": a.work_class,
                             "session": a.session_id, "wait": a.wait.get("kind", ""), "harness": a.harness,
                             "turns": a.turns, "since": a.updated_at,
                             **({"wait_temp": temperatures[a.id]} if a.state == "waiting" else {}),
                             **({"pid": a.pid} if a.state in ACTIVE and a.pid else {}),
                             **({"prompt_delivery": {"pending": True,
                                    "turn": a.wait["interactive_prompt_intent"].get("turn"),
                                    "resolution_required": a.state == "unknown",
                                    "reason": a.wait["interactive_prompt_intent"].get("resolution", ""),
                                   **({"explanation": delivery_recovery.explain(a.wait["interactive_prompt_intent"].get("resolution", ""))}
                                      if a.state == "unknown" else {}) }}
                                if isinstance(a.wait.get("interactive_prompt_intent"), dict) else {}),
                             **({"wait_observation": a.wait.get("observation_state", "unknown")}
                                if typed_wait(a.wait) else {})} for a in rows]}
        estop_generation = runner_estop.generation(self.cfg.state_dir)
        if estop_generation is not None:
            ack = self._fleet_estop_ack
            out["fleet_estop"] = {"marker_ns": estop_generation,
                                  "acknowledged_ns": ack if ack == estop_generation else None}
        if self._start_error and time.monotonic() < self._starts_paused_until:
            out["error"] = f"starts paused: {self._start_error}"   # alerting reads this field
        elif out["slots_by_class"]["fast"]["reserve"] >= out["cap"]:
            # Mesh can lower the effective cap after config validation.
            out["error"] = f"fast_reserve_slots must be less than the lane cap ({out['cap']})"
        refusals = self._coord("ws").restore_refusal_rows()
        if refusals:
            out["restore_refusals"] = refusals         # alerting reads count, target and error
        refused = self._coord("ws").suspend_refusal_rows()
        if refused:
            out["suspend_refusals"] = refused          # alerting reads count, site and error
        if self._queue_seen is not None:
            out["queue"], out["queue_at"] = self._queue_seen   # tasks it holds and does not run
        if self.memgate.holding:
            out["memory_hold"] = self.memgate.describe()
        if self.loadgate.holding:
            out["load_hold"] = self.loadgate.describe()
        if self._pool_hold:
            out["pool_hold"] = self._pool_hold
        if self._chat_error:
            out["chat_error"] = self._chat_error
        if self._chat_hold:
            out["chat_hold"] = self._chat_hold
        if self.chat is not None:
            out["chat_hold_since"] = int(self.chat.held_since) if self.chat.held_since else 0
        return out


def _lane_row(row: dict) -> bool:
    """A row the lane computed from its own state (cap, pause, attempts): not the placeholder of a lane
    that has published nothing yet, nor the bare error of a tick that raised."""
    return "attempts" in row


class TaskOwners:
    """Task id -> agent name, shared by every agent loop and the event endpoint thread; one lock guards it."""

    def __init__(self) -> None:
        self._owner: dict[str, str] = {}
        self._wait_events: dict[str, set[str]] = {}
        self._lock = threading.Lock()

    def mark_wait_event(self, names: set[str], task_id: str) -> None:
        with self._lock:
            for name in names:
                self._wait_events.setdefault(name, set()).add(task_id)

    def wait_events(self, name: str, *, consume: bool = False) -> set[str]:
        """Only the lane drains its events. A concurrent arrival stays queued for the next pass."""
        with self._lock:
            if consume:
                return self._wait_events.pop(name, set())
            return self._wait_events.get(name, set()).copy()

    def get(self, task_id: str) -> str:
        with self._lock:
            return self._owner.get(task_id, "")

    def set(self, task_id: str, name: str) -> None:
        with self._lock:
            self._owner[task_id] = name

    def replace_for(self, name: str, mine: set[str]) -> None:
        """This agent now holds exactly ``mine``: forget the rest of its tasks, record these."""
        with self._lock:
            for tid in [k for k, v in self._owner.items() if v == name and k not in mine]:
                del self._owner[tid]
            for tid in mine:
                self._owner[tid] = name

    def as_dict(self) -> dict[str, str]:
        with self._lock:
            return dict(self._owner)


class ShipDue:
    """Cards that may have come back to an author lane with a reviewer's SHIP, per lane: task id ->
    (next look, give up), monotonic. Filled by the Mesh event endpoint (the card assigned to or updated
    for the lane) and by a reviewer lane whose review turn on the card has let the card go; read by the
    author lane between the steps of its tick (``AgentRunner._ship_due_pass``). The runner's merge wait is
    then declared seconds after the hand-back, not in the start phase of the author's next tick
    (2026-11-17: busy lane ticks 135-274 s, SHIP -> declaration 79-273 s, the merge gate one tick later
    still). Shared by every lane thread and the event thread; one lock guards it."""

    def __init__(self, poke=None) -> None:
        self._due: dict[str, dict[str, tuple[float, float]]] = {}
        self._lock = threading.Lock()
        self._poke = poke

    def add(self, names, task_id: str, poke: bool = False) -> None:
        """Due now for each of these lanes; ``poke`` also ends their wait between ticks."""
        mono = time.monotonic()
        names = sorted({n for n in names if n})
        if not names or not task_id:
            return
        with self._lock:
            for name in names:
                self._due.setdefault(name, {})[task_id] = (mono, mono + SHIP_DUE_TTL_SECONDS)
        if poke and self._poke is not None:
            self._poke(names)

    def take(self, name: str) -> list[str]:
        """This lane's cards due now; each is due again after SHIP_DUE_RECHECK_SECONDS unless dropped.
        An entry older than SHIP_DUE_TTL_SECONDS is forgotten: the ordinary start path has it."""
        mono = time.monotonic()
        with self._lock:
            lane = self._due.get(name)
            if not lane:
                return []
            out = []
            for tid, (due, expires) in list(lane.items()):
                if mono >= expires:
                    del lane[tid]
                elif mono >= due:
                    out.append(tid)
                    lane[tid] = (mono + SHIP_DUE_RECHECK_SECONDS, expires)
            return out

    def drop(self, name: str, task_id: str) -> None:
        with self._lock:
            (self._due.get(name) or {}).pop(task_id, None)

    def due(self, name: str) -> list[str]:
        with self._lock:
            return sorted(self._due.get(name) or {})


def chat_lanes(cfg) -> list:
    """The lanes of the configured chat agents for a chat process: ``AgentRunner`` objects that nothing
    ticks, each with its own connection to the shared store. Building one starts no session, runs no git
    and calls nothing remote; ``serve_chat`` asks Mesh who each agent is."""
    wanted = set(cfg.chat_agents)
    return [AgentRunner(cfg, a, Store(cfg.state_dir / "runner.sqlite")) for a in cfg.agents if a.name in wanted]


class Runner:
    def __init__(self, cfg: RunnerConfig, lock: bool = True, *, startup_lock=None,
                 limit_routers: Mapping[str, LimitRouter] | None = None):
        """Wire trusted, in-process limit consumers for explicitly named lanes."""
        routers = dict(limit_routers or {})
        configured_lanes = {agent.name for agent in cfg.agents}
        for lane, router in routers.items():
            if lane not in configured_lanes or not callable(router):
                raise ValueError(f"invalid limit router for lane {lane!r}")
        runtime_identity.check(cfg.runtime_identity, os.environ)
        self.cfg = cfg
        native_result_config.state(cfg)
        self.config_reload = config_reload.Reload(cfg)
        os.umask(0o077)                    # stream logs and the registry hold task content and tokens
        cfg.state_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        self._lock = None
        if lock:
            self._lock = startup_lock if startup_lock is not None else launch_guard.inherited_lock(cfg)
            if self._lock is None:
                self._lock = open(cfg.state_dir / "runner.lock", "w")
                try:
                    fcntl.flock(self._lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    raise AlreadyRunning(f"another runner owns {cfg.state_dir}") from None
        if lock:
            # the owner of the state directory turns old pause markers into tokens, once, before any tick
            legacy_pause = op_pause.migrate_legacy(cfg.state_dir, [a.name for a in cfg.agents])
        else:
            # a read-mostly tool beside the service moves nothing: it reads any marker still there
            legacy_pause = {op_pause.EVERY}
        self.store = Store(cfg.state_dir / "runner.sqlite")
        self._orphan_reap_due = 0.0
        # Refuse the full old configuration before constructing any lane or
        # invoking its account environment helper. A removed lane's historical
        # rows and fence can remain in this registry without disabling others.
        for agent in cfg.agents:
            lane_admission.preflight(self.store, cfg, agent)
        self.reconcile_lanes()
        github = GitHub(cfg.github_token, cfg.github_api_url, cfg.github_orgs) if (cfg.github_orgs or cfg.github_token) else None
        gitlab = GitLab(cfg.gitlab_url, cfg.gitlab_token, github) if (cfg.gitlab_url or github) else None
        # one sqlite connection per agent: each agent ticks in its own thread (run_forever)
        self.agents = [AgentRunner(cfg, a, Store(cfg.state_dir / "runner.sqlite"), gitlab=gitlab,
                                   limit_router=routers.get(a.name))
                       for a in cfg.agents]
        if self.agents:                    # one host, one memory and one load gate for every agent thread
            for ar in self.agents[1:]:
                ar.tokenledger = self.agents[0].tokenledger
                ar.memgate = self.agents[0].memgate
                ar.loadgate = self.agents[0].loadgate
                ar.ramp = self.agents[0].ramp          # its gates are the shared ones above
        self._latest: dict[str, tuple[dict, float]] = {}
        self._checkpoint_beats: dict[str, progress.CheckpointBeat] = {}
        self._tick_done: dict[str, float] = {}       # per agent: when its last tick returned
        self._tick_failed: dict[str, str] = {}       # per agent: the error of its last tick, if it raised
        self._ignored_next = 0.0
        self.checkpoint_gc_freed_bytes = 0
        self.checkpoint_bytes: int | None = None     # None until the first measurement
        self._started = time.time()
        self._latest_lock = threading.Lock()
        self._wake_gen: dict[str, int] = {}    # per agent, bumped by a Mesh event addressed to it
        self._task_owner = TaskOwners()        # task id -> agent name, learnt from each agent's polls
        self.roots = wait_roots.RootRadar(cfg)  # read by every lane, refreshed off the main loop
        self.ship_due = ShipDue(self.wake)      # cards handed back to an author lane, looked at between its steps
        for ar in self.agents:
            ar.owners = self._task_owner
            held = ar.store.by_state(ar.agent.name, ("waiting",))
            self._task_owner.replace_for(ar.agent.name, {a.task_id for a in held})
            ar.legacy_pause = legacy_pause
            ar.roots = self.roots
            ar.lanes = self.agents             # whom a question can reach: an agent's lanes by workspace
            ar.ship_due = self.ship_due

    def wake(self, names=()) -> None:
        """Make the loops of these agents poll now, not at poll_seconds; nobody else wakes."""
        for name in names:
            self._wake_gen[name] = self._wake_gen.get(name, 0) + 1

    def wake_event(self, kind: str, payload: dict) -> list[str]:
        """Wake only the agents a Mesh event is about: the assignee in the payload, or the agent known to
        hold ``task_id``. An event nobody can be named for wakes no one: the regular poll finds its
        work. An agent's own comment never wakes it (the runner's own writes must not feed back)."""
        if kind in ("access.restored", "auth.recheck"):
            from . import access_recovery, auth_recovery
            try:
                consumer = auth_recovery if kind == "auth.recheck" else access_recovery
                names = consumer.consume(self, payload)
                if kind == "auth.recheck":
                    # Invalid/replayed events never drain somebody else's work.
                    # An interrupted CAS delivery is recovered by the lane loop.
                    ar = next((ar for ar in self.agents if ar.agent.name in names), None)
                    return auth_recovery.deliver(self, ar) if ar else []
            except Exception as exc:
                # A probe/store outage retains the hold; never echo API/hook data.
                log.warning("%s recovery unavailable: %s", kind, type(exc).__name__)
                return []
            self.wake(names)
            return names
        names: set[str] = set()
        assignee, task_id, author = (str(payload.get(k) or "") for k in ("assignee_id", "task_id", "author_id"))
        owner = self._task_owner.get(task_id) if task_id else ""
        if assignee:
            names |= {ar.agent.name for ar in self.agents if ar.agent_id == assignee}
            if task_id and names:
                self._task_owner.set(task_id, next(iter(names)))
        if owner:
            names.add(owner)
        if author:                                       # author_id is a Mesh agent id: map it to the loop's name
            author_names = {ar.agent.name for ar in self.agents if ar.agent_id == author}
            names -= author_names
        if task_id:
            self._task_owner.mark_wait_event(names, task_id)
        due = getattr(self, "ship_due", None)
        if kind in SHIP_DUE_EVENTS and task_id and due is not None:
            # the card may have come back with a reviewer's SHIP: the lane looks between its steps, not at
            # its next start phase (the lane checks locally first, so an event on a held card costs nothing)
            due.add(names, task_id)
        self.wake(sorted(names))
        return sorted(names)

    def _sleep(self, stop: threading.Event, seconds: float, name: str, gen: int, not_before: float = 0.0) -> None:
        """Wait out the poll interval; a stop or a Mesh event addressed to this agent (``wake``) ends it
        early, but not before ``not_before`` (monotonic): events inside that window collapse into one tick."""
        end = time.monotonic() + seconds
        while time.monotonic() < end and (self._wake_gen.get(name, 0) == gen or time.monotonic() < not_before):
            if stop.wait(min(0.5, max(0.0, end - time.monotonic()))):
                return

    def reconcile_lanes(self) -> None:
        if self._lock is None:
            return
        count = self.store.archive_absent_lanes({agent.name for agent in self.cfg.agents})
        if count:
            log.info("archived %d attempts of lanes absent from this host", count)

    def tick(self) -> list[dict]:
        config_reload.poll_runner(self)
        self.reap_interactive_orphans()
        out = []
        for ar in self.agents:
            try:
                config_reload.sync_lane(self, ar)
                out.append(ar.tick())
            except Exception as e:     # one agent's failure must not stop the others
                log.exception("%s: tick failed: %s", ar.agent.name, e)
                out.append({"agent": ar.agent.name, "error": str(e)[:300]})
        self.write_status(out)
        return out

    def reap_interactive_orphans(self) -> None:
        now = time.monotonic()
        if now < self._orphan_reap_due:
            return
        self._orphan_reap_due = now + interactive.REAP_EVERY_SECONDS
        cfg = self.cfg
        agents = [agent.name for agent in cfg.agents]
        sockets = [None]
        if cfg.lane_write_boundary:
            sockets.append(cfg.lane_write_boundary.tmux_socket)
        for socket in sockets:
            try:
                interactive.reap_orphans(interactive.Tmux(cfg.tmux_binary, socket_path=socket),
                                         self.store, cfg.state_dir, agents)
            except (OSError, ValueError, subprocess.SubprocessError) as e:
                log.warning("interactive orphan reap: %s", e)

    def outcome_sources(self) -> dict[str, dict[str, int]]:
        """How settled turns ended since start, all agents: {source: {harness: turns}}, source typed
        or none (text is not read, so comment / final_text no longer occur)."""
        total: dict[str, dict[str, int]] = {}
        for ar in getattr(self, "agents", ()):                   # a partly built Runner has no agents yet
            counted = getattr(ar, "outcome_sources", None)      # a stand-in agent may count nothing
            for source, by_harness in (counted() if callable(counted) else {}).items():
                for harness, n in by_harness.items():
                    total.setdefault(source, {})[harness] = total.get(source, {}).get(harness, 0) + n
        return total

    def write_status(self, out: list[dict]) -> None:
        """status.json for operators."""
        runner_status.publish(self, out, time.time())

    def _prune_ignored_if_due(self) -> None:
        """Start the periodic regenerable-dir cleanup off the main loop (it must never delay
        write_status); one pass at a time, all pools share a single deadline."""
        cfg = self.cfg
        if time.monotonic() < self._ignored_next:
            return
        worker = getattr(self, "_ignored_worker", None)
        if worker is not None and worker.is_alive():
            return
        self._ignored_next = time.monotonic() + max(1.0, cfg.ignored_cleanup_interval_minutes) * 60
        self._ignored_worker = threading.Thread(target=self._prune_ignored_pass, name="ignored-cleanup", daemon=True)
        self._ignored_worker.start()

    def _prune_ignored_pass(self) -> None:
        # This worker is not a lane's thread. A lane's Store belongs to its agent thread: a statement of
        # this pass open on it made the lane's next write fail at once with "database is locked", the
        # busy timeout unused, and its tick fail. The pass works through its own connection.
        own: dict[Path, Store] = {}

        def pool_of(ar):
            store = getattr(ar.pool, "store", None)
            if not isinstance(store, Store):
                return ar.pool                     # no Store behind it: nothing shared
            if store.path not in own:
                own[store.path] = Store(store.path)
            return ar.pool.on_store(own[store.path])

        try:
            Runner._prune_pools(self, pool_of)
        finally:
            for store in own.values():
                store.close()
        self._measure_checkpoints()

    def _prune_pools(self, pool_of) -> None:
        cfg = self.cfg
        from . import pool_ops
        deadline = time.monotonic() + 120          # one budget for the whole pass, not per agent
        for ar in self.agents:
            if time.monotonic() >= deadline:
                break
            try:
                res = pool_ops.prune_checkpoints(pool_of(ar), grace_hours=cfg.checkpoint_gc_grace_hours, apply=True,
                                                 deadline=deadline)
                self.checkpoint_gc_freed_bytes = getattr(self, "checkpoint_gc_freed_bytes", 0) + res["freed_bytes"]
            except Exception as e:
                log.warning("%s: checkpoint gc failed: %s", ar.agent.name, e)
        # Old-format waiting snapshots shed their caches in the live runner (the CLI cannot: the runner
        # owns the state directory). One snapshot at a time, its own budget, after prune and cleanup, so a long
        # snapshot never delays them; no new snapshot is started once the budget is spent.
        compact_deadline = time.monotonic() + 600
        for ar in self.agents:
            if time.monotonic() >= compact_deadline:
                break
            try:
                res = pool_ops.compact_checkpoints(pool_of(ar), apply=True, deadline=compact_deadline)
                self.checkpoint_gc_freed_bytes = getattr(self, "checkpoint_gc_freed_bytes", 0) + res["freed_bytes"]
                if res.get("errors"):
                    log.warning("%s: checkpoint compact: %d error(s), see earlier lines", ar.agent.name, res["errors"])
            except Exception as e:
                log.warning("%s: checkpoint compact failed: %s", ar.agent.name, e)

    def _measure_checkpoints(self) -> None:
        """Total WAIT-snapshot size for status.json, the gauge and the alert. A budget overrun is
        reported, not enforced by deleting: a snapshot is the only copy of a waiting card's
        uncommitted work."""
        from . import pool_ops
        try:
            self.checkpoint_bytes = pool_ops.checkpoint_bytes(self.cfg.pool_root)
        except (WorkspaceError, OSError, subprocess.SubprocessError) as e:
            log.warning("checkpoint size: %s", e)
            return
        budget = int(self.cfg.checkpoint_budget_gb * 1024 ** 3)
        if budget and self.checkpoint_bytes > budget:
            log.warning("checkpoints use %.1f GiB, over the %.1f GiB budget", self.checkpoint_bytes / 1024 ** 3,
                        self.cfg.checkpoint_budget_gb)

    def _tick_agent(self, ar: AgentRunner) -> dict:
        status = getattr(ar, "status", None)
        started, started_wall = time.monotonic(), time.time()
        checkpoint_beat = progress.CheckpointBeat(started_wall)
        with self._latest_lock:   # no row of its own yet (first tick, or the last one raised): publish early
            eager = not _lane_row(self._latest.get(ar.agent.name, ({}, 0.0))[0])
            self._checkpoint_beats[ar.agent.name] = checkpoint_beat
        progress.bind((lambda: self._pulse(ar, status, started_wall)) if callable(status) else None,
                      PULSE_SECONDS, eager=eager, checkpoint_beat=checkpoint_beat)
        try:
            config_reload.sync_lane(self, ar)
            out = ar.tick()
        except Exception as e:         # one agent's failure must not stop the others
            log.exception("%s: tick failed: %s", ar.agent.name, e)
            out = {"agent": ar.agent.name, "error": str(e)[:300]}
        finally:
            steps = progress.unbind()
        took = time.monotonic() - started
        if took >= SLOW_TICK_SECONDS:
            slow = sorted(steps.items(), key=lambda kv: -kv[1])[:4]
            log.warning("%s: tick took %.0fs (%s)", ar.agent.name, took,
                        ", ".join(f"{name} {secs:.0f}s" for name, secs in slow if secs >= 1) or "no phase over 1s")
        with self._latest_lock:
            self._checkpoint_beats.pop(ar.agent.name, None)
            self._latest[ar.agent.name] = (out, time.time())
            self._tick_done[ar.agent.name] = time.time()
            failed = "error" in out and "attempts" not in out      # the row of a tick that raised
            self._tick_failed[ar.agent.name] = out["error"] if failed else ""
        return out

    def _pulse(self, ar: AgentRunner, status, started: float) -> None:
        """The lane's row recomputed from inside its tick (lane thread only: ``status`` reads the lane's
        own connection). Its ``tick_at`` is the time of this publication, as for a finished tick. The
        error of a failed previous tick stays until a tick finishes."""
        row = dict(status(), tick_running_since=round(started), tick_step=progress.current_step())
        with self._latest_lock:
            failed = self._tick_failed.get(ar.agent.name)
            if failed and "error" not in row:
                row["error"] = failed
            self._latest[ar.agent.name] = (row, time.time())

    def _merge_job_loop(self, ar: AgentRunner, stop: threading.Event) -> None:
        """Pinned job waits have their own observer, independent of long lane ticks.

        No starts, sessions or checkout acquisition. Each observer owns its SQLite
        connection and in-flight gate jobs; the ordinary lane skips these waits.
        """
        store = None
        observer = None
        try:
            store = Store(self.cfg.state_dir / "runner.sqlite")
            while not stop.is_set():
                try:
                    waiting = [a for a in store.by_state(ar.agent.name, ("waiting",)) if merge_job.active(a.wait)]
                    if waiting and observer is None:
                        observer = AgentRunner(ar.cfg, ar.agent, store, gitlab=ar.gitlab)
                        observer.legacy_pause = ar.legacy_pause
                        observer.lanes = self.agents
                        observer.owners = self._task_owner
                    if waiting:
                        config_reload.sync_lane(self, observer)
                        # Identity only: a source observer must never refresh repo
                        # grants or otherwise operate the lane's workspace pool.
                        me = observer.mesh.me()
                        observer.me = me.get("agent", me)
                        observer.effects.agent_id = observer.agent_id
                        for a in waiting:
                            observer._guard(a, "merge-job-wake", observer._wake_budgeted)
                            if (store.get(a.id) or a).state != "waiting":
                                self.wake([ar.agent.name])
                except Exception as e:         # one unavailable read leaves the registration intact
                    log.warning("%s: merge-job observer: %s", ar.agent.name, type(e).__name__)
                stop.wait(merge_job.POLL_SECONDS)
        finally:
            ar._merge_job_service = False
            if store is not None:
                store.close()

    def _agent_loop(self, ar: AgentRunner, stop: threading.Event) -> None:
        """Each agent on its own cadence: a slow Mesh read or a long settle for one
        agent no longer delays every other agent's wakes and starts."""
        try:
            while not stop.is_set():
                started = time.monotonic()
                from . import auth_recovery
                try:
                    auth_recovery.deliver(self, ar)
                    pending_auth = auth_recovery.pending(self, ar)
                except Exception as exc:
                    log.warning("auth wake delivery unavailable: %s", type(exc).__name__)
                    pending_auth = {}
                gen = self._wake_gen.get(ar.agent.name, 0)
                result = self._tick_agent(ar)
                if "error" not in result and pending_auth:
                    try:
                        auth_recovery.acknowledge(self, ar, pending_auth)
                    except Exception as exc:
                        log.warning("auth wake acknowledgement unavailable: %s", type(exc).__name__)
                self._sleep(stop, max(MIN_SLEEP_SECONDS, self.cfg.poll_seconds - (time.monotonic() - started)),
                            ar.agent.name, gen, not_before=started + WAKE_DEBOUNCE_SECONDS)
        except BaseException as e:       # a dead loop must show at once, not as a stale healthy row
            log.critical("%s: agent loop died: %r", ar.agent.name, e)
            with self._latest_lock:
                self._latest[ar.agent.name] = ({"agent": ar.agent.name, "error": f"agent loop died: {e!r}"[:300]},
                                               time.time())

    def snapshot(self, now_unix: float | None = None) -> list[dict]:
        """Latest row per agent. ``tick_at`` is when that row was computed: at the end of a tick or,
        inside a long one, by its last progress beat (then ``tick_running_since`` and ``tick_step``
        say which tick and phase). During checkpoint IO a beat refreshes the cached row without a status
        read. ``tick_done_at`` is when the last tick returned. An agent with
        neither a finished tick nor a beat for STALL_TICKS polls (and at least STALL_MIN_SECONDS)
        is reported as an error, so a wedged thread shows in status and metrics instead of a
        frozen healthy row; a long tick that keeps making progress is not wedged."""
        now_unix = time.time() if now_unix is None else now_unix
        limit = max(STALL_MIN_SECONDS, STALL_TICKS * self.cfg.poll_seconds)
        out = []
        with self._latest_lock:
            latest = dict(self._latest)
            done = dict(self._tick_done)
            beats = dict(self._checkpoint_beats)
        for ar in self.agents:
            row, at = latest.get(ar.agent.name, ({"agent": ar.agent.name}, self._started))
            beat = beats.get(ar.agent.name)
            pulse = beat.latest if beat is not None else None
            if pulse is not None and pulse[0] > at and _lane_row(row):
                at, step = pulse
                row = dict(row, tick_running_since=round(beat.started), tick_step=step)
            row = dict(row, tick_at=round(at))
            pause_status = getattr(ar, "pause_status", None)
            if pause_status is not None:
                row.update(pause_status())
            if ar.agent.name in done:
                row["tick_done_at"] = round(done[ar.agent.name])
            if now_unix - at > limit:
                row["error"] = f"no tick finished for {int(now_unix - at)}s"
            out.append(row)
        return out

    def _await_first_rows(self, stop: threading.Event, budget: float = FIRST_STATUS_SECONDS) -> None:
        """Wait for the first real row or tick error, at most ``budget`` seconds.

        A silent peer keeps its unknown-state placeholder until it reports. Its Mesh
        read must not delay the receipt or the rows of lanes already serving work.
        """
        deadline = time.monotonic() + budget
        while not stop.is_set():
            with self._latest_lock:
                rows = {ar.agent.name: self._latest.get(ar.agent.name, ({}, 0.0))[0] for ar in self.agents}
            if not rows or any(_lane_row(row) or "error" in row for row in rows.values()):
                return
            left = deadline - time.monotonic()
            if left <= 0:
                log.warning("first status without a row of its own for %d lane(s): %s", len(rows),
                            ", ".join(list(rows)[:5]))
                return
            stop.wait(min(0.5, left))

    def _start_announce(self, stop: threading.Event) -> None:
        services.start_announce(self, stop)

    def _pools_changed(self, workspace_id: str) -> None:
        """One accepted publication changed the pool state: tell the owner threads once."""
        for ar in self.agents:
            ws = (ar.me or {}).get("workspace_id") or ""
            if ws and workspace_id and ws != workspace_id:
                continue                               # another workspace's change never wakes this lane
            ar.invalidate_capacity_holds("pool state changed")

    def _pools_observed(self, workspace_id: str, pools: dict) -> None:
        # The catalog thread replaces the snapshot; lane threads own SQLite writes.
        for ar in self.agents:
            ar.prestart.catalog_pools[workspace_id] = pools

    def _start_catalog(self, stop: threading.Event) -> None:
        """Apply the runtime catalog of each `[[catalog.workspace]]` and report on it (`[catalog] enabled`)."""
        if not self.cfg.catalog.enabled:
            return
        from .catalog import build_controllers, catalog_loop
        controllers = build_controllers(self.cfg)
        for ctl in controllers:
            ctl.on_change = self._pools_changed
            ctl.on_observed = self._pools_observed
        threading.Thread(target=catalog_loop, name="catalog", daemon=True,
                         args=(controllers, stop, self.cfg.catalog.interval_seconds)).start()
        log.info("catalog controller %s for %d workspace(s)", self.cfg.catalog.controller_ref, len(controllers))
        if self.cfg.catalog.execution_observations:
            self._start_observations(controllers, stop)

    def _start_observations(self, controllers, stop: threading.Event) -> None:
        """One publisher per catalog workspace, behind one router shared by every lane
        (`[catalog] execution_observations = true`): the org chart's observed route."""
        from .execution_observations import Publisher, Router, RunnerHook, Transport, binding_lookup, loop
        hooks = []
        for ctl in controllers:
            try:
                pub = Publisher(Transport(ctl.client, ctl.controller_ref), ctl.controller_ref, time.time)
                hooks.append(RunnerHook(pub, ctl.workspace_id, binding_lookup(ctl.catalog_dir, ctl.workspace_id)))
            except Exception as e:
                log.warning("execution observations %s: not started: %s", ctl.workspace_id[:8], type(e).__name__)
        if not hooks:
            return
        router = Router(hooks)
        for ar in self.agents:
            ar.observations = router
        threading.Thread(target=loop, name="execution-observations", daemon=True, args=(router, stop)).start()
        log.info("execution observations for %d workspace(s)", len(hooks))


    def _native_config_receiver(self, policy):
        return services.native_config_receiver(self, policy)

    def _start_extension(self, stop: threading.Event):
        return services.start_extension(self, stop)

    def run_forever(self, stop: threading.Event | None = None) -> None:
        stop = stop or threading.Event()
        self._started = time.time()
        threads = [threading.Thread(target=self._agent_loop, args=(ar, stop), name=f"agent-{ar.agent.name}",
                                    daemon=True) for ar in self.agents]
        if self._lock is not None:
            threads.append(threading.Thread(target=retention.run, args=(self.store.path, stop),
                                            name="registry-retention", daemon=True))
        for ar in self.agents:
            if self.cfg.merge_command and ar.merge_enabled:
                ar._merge_job_service = True
                threads.append(threading.Thread(target=self._merge_job_loop, args=(ar, stop),
                                                name=f"merge-job-{ar.agent.name}", daemon=True))
        admission_thread = services.start_artifact_peer(self, stop)
        isolated_thread = services.start_isolated_operation(self, stop)
        self._start_catalog(stop)
        for t in threads:
            t.start()
        if admission_thread is not None:
            threads.append(admission_thread)
        if isolated_thread is not None:
            threads.append(isolated_thread)
        self._start_announce(stop)
        services.start_chat(self, stop)
        self.answer_desk = answer_desk.build(self.cfg, self.agents)    # None unless cardless_question_lanes
        if self.answer_desk is not None:
            self.answer_desk.start(stop)
        services.start_meta_receiver(self, stop)
        service = self._start_extension(stop)
        self.supervisor = Supervisor(self.cfg, startup_lock=self._lock)
        self.supervisor.start()
        try:
            self._await_first_rows(stop)
            while not stop.is_set():
                if config_reload.poll_runner(self):
                    break
                self._prune_ignored_if_due()
                self.reap_interactive_orphans()
                self.roots.refresh_if_due()
                self.write_status(self.snapshot())
                config_reload.wait_runner(self, stop, self.cfg.poll_seconds)
        finally:
            # let every agent finish its tick: a thread cut between spawn and the
            # store update would leave a session the next start does not know about
            stop.set()
            self.supervisor.terminate()               # the services drain while the lanes finish their ticks
            if service:
                service.shutdown()
            deadline = time.monotonic() + STOP_GRACE_SECONDS
            for t in threads:
                t.join(timeout=max(0.1, deadline - time.monotonic()))
            self.supervisor.wait()
            self.write_status(self.snapshot())
