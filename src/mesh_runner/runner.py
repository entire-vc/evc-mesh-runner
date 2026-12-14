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
import copy
import dataclasses
import datetime as dt
import fcntl
import hashlib
import json
import logging
import math
import os
import re
import shlex
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import uuid
from collections.abc import Mapping
from contextlib import nullcontext
from types import SimpleNamespace
from pathlib import Path

from . import acp_lifecycle
from . import answer_desk
from . import bob_checkout_scope
from . import checkout_scope
from . import config_ops_start
from . import artifact_peer
from .runner_messages import (
    verdict_line,
    QUOTA_HINT,
    NEUROHUB_DELIVERY_UNKNOWN,
    POLICY_REFUSAL_HINT,
    NO_SESSION_HINT,
    unknown_comment,
    unsent_scope_comment,
    own_cut_comment,
    public_harness_error,
    SECRET_SHAPES,
    startup_error_excerpt,
    UNKNOWN_QUIET_MINUTES,
    ADDRESS,
    HANDLE,
    addressed,
    mention_request,
    GATE_PUBLIC_REASONS,
    TASK_WRITER_REFUSAL,
    _writer_reason,
    CAPACITY_CLASS_REASONS,
    POOL_HOLD_REF,
    pool_hold_ref,
    _is_capacity_hold_reason,
    gate_hold_reason,
)
from . import runtime_identity
from . import lane_transfer
from . import lane_admission
from . import lane_writer_lock
from .lane_write_policy import LaneWritePolicy
from .merge_command import MERGE_QUEUED, MERGE_RIGHTS, merge_404, render_argv, run as run_merge_command
from . import merge_job
from . import __version__
from . import effort_policy
from . import profile_runtime
from . import api_mode
from . import pricing
from . import prechange_verdict
from . import turn_usage
from . import checkout_fence
from . import chat_diag
from . import op_pause
from . import progress
from . import spend
from . import receipt_spend
from . import operator_alert
from . import harness_hold
from . import first_start, start_hold
from .first_start import GAVE_UP_REFED_NOTE, LEFT_WHILE_IDLE
from . import prestart_hold
from . import op_resolve
from . import delivery_resolution
from . import asks
from . import card_wait_reconcile
from . import limit_hold
from .limit_routing import LimitRequest, LimitRouter, ReleasedAdmission
from . import deploy_inventory
from . import next_action
from . import merge_order, ship_handoff
from . import reviewer_merge
from . import source_review
from . import review_cap
from . import inputs
from . import prompt as prompts
from . import repo_admission
from . import waiting_worktrees
from . import local_canon
from . import repo_requirements
from . import repo_access
from . import checkpoint_admission
from . import maintenance
from . import delivery_requests, mention_replay
from . import task_env_hold, unsent_owner_pause
from . import neurohub_work, single_start, start_gate, start_queue
from .neurohub_work import NEUROHUB_ENV_HOLD, TaskEnvHeld
from .start_gate import GATE_HOLD, GATE_HOLD_TASK, GATE_HOLD_SECONDS, TASK_HOLD_SECONDS, OVERFLOW_KEY
from . import headless_acceptance
from . import workspace_requests
from . import rendezvous, rendezvous_requests
from . import workspace_readiness
from . import auth
from . import launch_readiness
from . import launch_probe
from . import interactive
from . import path_guard
from . import delivery_recovery
from . import launch_guard
from . import watchdog
from . import spend_attribution
from .adapters.base import Adapter, Launch, LaunchExecError, LaunchProbeDenied, TurnResult, group_alive, interrupt_group, pid_reused, proc_stamp, read_events
from .adapters.acp import ACPAdapter
from .acp_bridge import MESH_KEY_ENV as ACP_MESH_KEY_ENV
from .adapters.claude import ClaudeAdapter
from .adapters.codex import CodexAdapter
from .adapters.agy import AgyAdapter
from .adapters.kimi import KimiAdapter
from .adapters import neurohub
from .adapters.zcode import ZCodeAdapter
from . import queue_wait
from . import queue_order
from . import wait_roots
from . import native_result_wait, native_result_resume, native_result_rebind, native_result_config
from . import named_result_wait
from . import shared_result_wait
from . import shared_result_resume
from . import gmail_watch
from . import lifecycle
from . import lifecycle_wait
from . import services
from . import recovery_wait
from . import stall_wait
from . import config_reload, runner_status
from . import config as config_mod
from .config import AgentConfig, ConfigError, RunnerConfig, bind_lane_write_policy, read_env_file
from .effects import (ACCESS_LABELS, BACKLOG_BLOCKER, EDGE_REMOVED_MARK, DECISION_REQUEST_LABEL, SKIP_EVALUATE, SKIP_EVERY, Effects, own_schedule,
                      own_schedule_of, skip_state, is_ops_request, REVIEW_ASSIGNMENT_REASON, SKIP_REVISION)
from .chat import ChatConfigError, ChatKeeper, ChatSpec, env_digest
from .hostmem import LoadGate, LoadThresholds, MemoryGate, StartRamp, Thresholds
from .gitlab_reads import GitLabDown, GitLabReads, TargetUnreadable
from .mesh import Checkout, MeshClient, MeshError, automation_comment
from .outcome import QUOTA_TIME_WAIT_GUIDANCE, quota_time_wait, open_mr_time_wait_guidance, QUEUE_WAIT_GUIDANCE, MANUAL_WAIT_GUIDANCE, DECISION_WAIT_GUIDANCE, Outcome, from_typed, typed_unparsed, foreign_code_wait, mr_merged_wait

_RECEIPT_WAIT_RETIRED_GUIDANCE = (
    "invalid receipt wait: `WAIT receipt` is no longer supported; use another declared wait."
)
from . import gate_owner
from . import card_wait
from .selection import (AMBIGUOUS, CLOSED, StatusCategories, _read_unique_elsewhere, blocking_edges, blocking_tasks,
                        known_category, order, parse_time, start_after_hold, static_skip_reason)
from .store import ACTIVE, OPEN, Attempt, Store, iso, now
from . import observation_budget
from .wake import (_read_pinned, ci_result_detail, GitHub, GitLab, red_merge_statuses, wait_generation, changed_since, check as wake_check, foreign_comment, foreign_comments, is_human_comment, wakes_on_comment,
                   own_card_comment_event,
                   GITLAB_MR_URL, gitlab_mr_targets, vcs_event, typed_event, typed_wait, ci_delivery_key, ci_observation,
                   ci_observation_gen, ci_attempt_baseline, manual_pipeline_text, pipeline_host, owner_action_delivered, Delivered, PIPELINE_DONE,
                   blocked_mr_next_step, foreign_mr_next_step, mr_merge_blocker, is_foreign, split_provider, target_jobs_state, UnknownJobs)
from .workspace import (
    DIRTY_HOLD_NOTE, BranchInUse, CheckpointSuspendError, InventoryError, MaintenanceHeld,
    OwnershipAdmissionRefused, RepoSpec, RestoreRefused, WorkspaceError, WorkspacePool,
    _run_git as run_workspace_git, base_lock as maintenance_lock, workspace_execution_policy,
)
from .workspace_scope import (RECEIPT_KEY, assignment_problem, metadata_instructions, metadata_only, metadata_receipt,
                              read_only, recorded_scope)
from .attempt_lifecycle import AttemptLifecycle
from .gate_coordinator import GateCoordinator
from .merge_coordinator import MergeCoordinator
from .review_coordinator import ReviewCoordinator
from .wake_dispatcher import WakeDispatcher
from .workspace_coordinator import WorkspaceCoordinator

log = logging.getLogger("mesh_runner")

WORKING = {"todo", "in_progress"}
REVIEWING = {"review"}
REVIEW_REFEED_MAX = dt.timedelta(days=1)   # default; RunnerConfig.review_refeed_hours sets it
REVIEW_MIN_AGE = dt.timedelta(minutes=10)
DAILY_CAP_NOTES = ("turn budget",)   # failed by the per-day turn budget with no lead to take it
CHECKOUT_PENDING = "checkout_pending"   # store mark: {session_id, request_id} of an acquire whose answer was lost
RELEASE_PENDING = "release_pending"     # store mark: the lease of a release whose answer never came (token kept)
# store mark: the turn the runner settled as "no outcome" and corrects. {"attempt", "turn", "since"}: a turn command
# Mesh recorded after that settle (an interactive session that went on by itself) belongs to that turn.
NO_OUTCOME_WINDOW = "no_outcome_window"
RELEASE_RETRY_SECONDS = (30, 120, 300)  # backoff between retries of a pending release; the last step repeats
# turn ends whose writer gave its capacity back: the lane-wide capacity hold is lifted at once, so
# the next card of the same identity asks the gate again instead of waiting out the hold's backoff.
# An unsent end (the prompt never pasted, the writer gone) frees its slot like an ordinary turn end.
CAPACITY_RELEASING_OUTCOMES = ("turn-end", "pre-send-unsent")
GATE_RELEASE_PENDING = "gate_release_pending"   # store mark: a gate reservation whose release was not confirmed
GATE_RELEASE_WARN = 24 * 3600           # legacy constant kept for compatibility
GATE_RELEASE_MAX_RETRIES = 10           # bounded retries before escalating and stopping the retry loop
TURN_CAP_WINDOW = 10                # turn cap: how many recent outcomes are looked at for progress
CAP_WAIT = "cap_wait"                # store mark: a capped task waiting for new input
# store mark: the UTC day a RUNNER GAVE UP with nobody above this agent started the card again in a fresh session
GAVE_UP_REFED = "gave_up_refed"
HANDBACK_WAIT = "handback_wait"      # store mark: the WAIT a review session handed the task back with
VCS_CAP_WAITS = ("pipeline", "mr", "merge")   # declared waits a cap evaluates instead of "any link change"
LOOP_COMMENT_MIN = 40               # loop guard: shortest gist (characters) of a comment that counts as news
LOOP_WINDOW = 50                    # loop guard: signatures / comment gists remembered within one window
LOOP_COMMENT_NOISE = (              # loop guard: what _comment_gist removes, in this order
    (re.compile(r"(https?://[^\s?#]+)\?[^\s#]*"), r"\1"),
    (re.compile(r"\b\d{4}-\d\d-\d\d(?:[t ]\d{1,2}:\d\d(?::\d\d(?:\.\d+)?)?(?:z|[+-]\d\d:?\d\d)?)?"), " "),
    (re.compile(r"\b\d{1,2}:\d\d(?::\d\d)?(?:\s?[ap]m)?\b"), " "),
    (re.compile(r"\b[0-9a-f]{7,64}\b"), " "),
    (re.compile(r"\d+"), " "),
)
LOOP_STREAK = "loop_streak"          # store mark: the task's run of turns without progress (loop_streak_limit)
RESTORE_REFUSALS = "restore_refusals"  # store mark: {count, first, last, target, error}: the card's refused restores in a row
RESTORE_REFUSALS_REPORT_SECONDS = 6 * 3600   # status.json keeps a streak this long after its last refusal (> 4 h resume quarantine)
SUSPEND_REFUSALS = "suspend_refusals"  # store mark: {count, first, last, attempt, site, error}: the card's refused snapshots in a row
# Steps whose PermissionError on a named path is held until that exact path's owner, mode or ACL changes
# (store mark ``permission_hold:<step>``, event ``workspace_permission_hold``) instead of the blind
# 15m..4h quarantine: the error never clears by itself, and a repaired path retries on the next tick.
# settle and prompt-delivery clear a released lease (``_clear_tree``) after its checkpoint.
PERMISSION_HOLD_STEPS = ("resume", "ready-workspace-suspend", "settle", "prompt-delivery")
CYCLE_TOLD = "cycle_told"            # store mark: JSON list of the wait-cycle signatures this card was told
CYCLE_TOLD_KEEP = 64                 # told signatures kept per card (oldest dropped first)
CAP_REASSIGNED = "cap_reassigned"    # store mark: the UTC day a cap moved this task to this agent
# why a question cannot reach its addressee: the agent is run here, but no lane of it serves this workspace
NO_LANE_HERE = "it has no lane of this runner in this workspace"
WAITING_FOR_INPUT = "waiting for new input after "      # hold reason of a capped task
DEAD_SLOT_RECHECK = 3600            # seconds between looks at the same held slot
DEAD_SLOT_PER_TICK = 3              # held slots examined per maintenance pass
OWNERSHIP_RETIRE_RECHECK = 3600     # seconds between looks at the same ownership-loss note
OWNERSHIP_RETIRE_PER_PASS = 25      # ownership-loss notes examined per maintenance pass
FINISHED_ATTEMPT = ("completed", "failed", "aborted")
# events of a review attempt that ended without deciding anything: it is not a review
REVIEW_NO_VERDICT_EVENTS = frozenset({"quiet_resolution", "operator_resolution", "no_outcome"})
TASK_WIDE = "*"     # marks agent for once-per-task limits that must hold across a reassignment
REVIEW_REFUSAL_GAP = dt.timedelta(hours=1)
REVIEW_REFUSALS_AFTER_NOTICE = 2      # refusals a card gets after a comment once its notice was given today    # refusals further apart than this are not one streak
OWN_REVIEW_RESENT = "sent to review again: the card stays in review, the review router assigns the reviewer"
CLOCK_SLACK = dt.timedelta(minutes=2)     # runner clock vs Mesh clock when matching comments to an attempt
SELF_ECHO = dt.timedelta(minutes=2)       # webhooks of the agent's own last push/merge land this late
# A persisted time WAIT is checked for an open merge request of its card at most this often (a Mesh
# links read and a forge read per check); a new time WAIT is checked once, when it is settled.
OPEN_MR_RECHECK_SECONDS = 600
GITHUB_PR_URL = re.compile(r"^https?://github\.com/([^/]+/[^/]+?)/pull/(\d+)")
ENUMERATED_VERDICTS = re.compile(r"\b(?:SHIP|DO-NOT-SHIP)\b\s*(?:/|\||,|\bor\b)\s*\b(?:SHIP|DO-NOT-SHIP)\b")


CARD_ID8 = re.compile(r"(?<![0-9a-f])[0-9a-f]{8}(?![0-9a-f])", re.I)   # a card short id named in MR text
MR_CARD_PROBES = 6                        # other cards read to find the one an MR is linked to
OPEN_CHILD = {"todo", "in_progress", "review", "backlog"}
ENV_PASSTHROUGH = ("PATH", "HOME", "USER", "LOGNAME", "SHELL", "LANG", "TMPDIR", "TERM", "TZ", "SSH_AUTH_SOCK")
ENV_COMMAND_PASSTHROUGH = frozenset({
    "PATH",
    "HOME",
    "USER",
    "LOGNAME",
    "SHELL",
    "TMPDIR",
    "LANG",
    "LC_ALL",
    "LC_CTYPE",
    "TERM",
    "TZ",
    "XDG_CONFIG_HOME",
    "XDG_DATA_HOME",
    "XDG_CACHE_HOME",
    "XDG_STATE_HOME",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "REQUESTS_CA_BUNDLE",
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "NO_PROXY",
    "http_proxy",
    "https_proxy",
    "no_proxy",
    "MESH_RUNNER_AUTH_PROFILE",
})
# Recovery of a headless print-mode turn that the provider's account limit ended before a session was bound
# (``_headless_quota_unbound``): the exact pending prompt is kept for fresh account admission.
HEADLESS_QUOTA_UNBOUND = "headless-quota-unbound"
# A headless CLI that exited on its own with an error before its stream opened a conversation (a model
# the account no longer offers, a bad flag): the prompt reached no model (``_headless_start_refused``).
# Unsent, never the ``unknown`` hold; the same harness is tried ``max_startup_failures`` times in a row,
# then the card goes up with the CLI's words. Its run is counted in START_REFUSED.
HEADLESS_START_UNSENT = "headless-start-unsent"
START_REFUSED = "headless_start_refused"
# The pause before a refused start's retry ({"attempt", "until"}): it outlives a runner restart, so the retry
# cannot come early and hand the card up before another card's refusal shows the cause is the host's.
START_PAUSE = "headless_start_pause"
# A provider-side outage, not a fault of the task: the CLI's typed auth failure, a 403 with no tokens,
# codex failing to reach its account service at TUI bootstrap. It passes without anyone's action.
PROVIDER_OUTAGE_HINT = re.compile(
    r"authentication_failed|API Error: 403|Request not allowed|workspace routing discovery failed"
    r"|account/read failed during TUI bootstrap|\b(?:server_)?overloaded\b", re.I)
OUTAGE_OWNER, OUTAGE_TASK, OUTAGE_PAUSE_KEY = "_runtime", "_provider_outage", "pause_until"
# The host's egress to a provider is down (agy: the Google tunnel wrapper refused the launch, exit 69).
# Retried like a provider outage, but it never pauses other lanes: their harnesses use other routes.
AUTH_HARNESSES = ("claude", "codex", "agy", *neurohub.HARNESSES)
AGY_AUTH_UNSENT = "agy-auth-unsent"
NEUROHUB_AUTH_UNSENT = "neurohub-auth-unsent"
NEUROHUB_BACKOFF_UNSENT = "neurohub-backoff-unsent"
NEUROHUB_SESSION_MISSING = "neurohub-session-missing-unsent"
EGRESS_HINT = re.compile(r"\begress_unavailable\b")
# Codex refuses to resume a child thread of another session (-32600, unloaded multi-agent v2, parent
# first): the same resume fails the same way, so it is not retried as an ordinary failed turn
UNSUPPORTED_RESUME_HINT = re.compile(
    r"multi-?agent v2|parent (?:thread )?(?:must be|first|not loaded)|resume .*child (?:thread|session)"
    r"|child (?:thread|session) .*(?:resume|parent)", re.I)


def cycle_signature(target8: str, other_task_id: str, other_wait: dict) -> str:
    """Identity of one wait cycle: the awaited card and what its owner's wait asks. Times,
    attempt ids and whitespace are left out, so a restart, a replay or the same question
    declared again is the same cycle; a different question is a new one."""
    raw = "\x1f".join((target8, other_task_id, str(other_wait.get("kind") or ""),
                       str(other_wait.get("handle") or "").casefold(), str(other_wait.get("target") or ""),
                       " ".join(str(other_wait.get("line") or "").split())))
    return hashlib.sha256(raw.encode()).hexdigest()[:16]


def same_workspaces(pinned, current) -> bool:
    """The workspaces an unsent prompt was written for are the attempt's: the same leased paths in any order.
    On 2026-11-16/17 a lane's repositories came back in another order under three waiting attempts, and the
    order alone sent each to ``unknown``."""
    return isinstance(pinned, list) and sorted(map(str, pinned)) == sorted(map(str, current or []))


class LockLost(Exception):
    """A fenced write of the Runner was refused while it settled the turn: the settlement stops here and
    nothing more is written under the refused lock. The attempt has ended failed (``checkout lost``), or,
    when the lock went with the card (review, the turn's own command), it is settled again next tick."""


class AlreadyRunning(Exception):
    pass


@dataclasses.dataclass(frozen=True)
class OutcomeRead:
    """How a turn ended, as ``_read_outcome`` found it.

    ``source`` is where the outcome came from: ``typed`` (a Mesh turn command) or ``none``; text in a
    comment or in the final message is never an outcome.
    ``deferred``: Mesh could not be read, so the turn cannot be settled yet (retried on the next tick)."""
    outcome: Outcome | None
    at: str
    source: str = "none"
    deferred: bool = False


# ``_typed_outcome``: the typed outcome could not be read (Mesh error), as opposed to "there is none".
TYPED_UNREADABLE = object()


PROFILE_VAR = "MESH_RUNNER_PROFILE"
TASK_ROUTE_PREFIX = "runner-harness:"       # card label selecting a permitted alt harness for that card only
HARNESS_VAR = "MESH_RUNNER_HARNESS"         # env command: the harness this agent is routed to now
TASK_HARNESS_VAR = "MESH_RUNNER_TASK_HARNESS"   # to the env command: the harness this one card is routed to
TASK_PROFILE_VAR = "MESH_RUNNER_TASK_PROFILE"   # from env command: task-scoped profile resolved for this card
PRECHANGE_DIGEST_VAR = "MESH_RUNNER_PRECHANGE_DIGEST"   # from env command: bound object+profile+policy digest
PRECHANGE_TASK_MARK = "prechange_task"                  # durable mark: card requires task-scoped PRE-CHANGE gate
PRECHANGE_KNOWN_MARK = "prechange_v2_known"             # task-wide durable mark: card is typed PRE-CHANGE v2
# to the env command, on the standing chat's read only: the chat harnesses it can run, home first, so an
# operator route may answer with one of them instead of a card-only harness (agy, kimi); a request, never env
STANDING_CHAT_VAR = "MESH_RUNNER_STANDING_CHAT_HARNESSES"
# to the env command: why this env is built (chat-check / start / resume / probe / merge-gate / lane), so its
# log tells a routine build from a session (re)launch; a request, never session env
ENV_REASON_VAR = "MESH_RUNNER_ENV_REASON"
# A provider refused a card's content on one harness (Claude ``stop_reason: refusal``): the same session there
# is refused again. The card goes on the lane's other harness of this pair, if the lane has it; the route is
# a local mark of this agent and card, other cards of the lane keep the lane's route.
PROVIDER_REFUSAL_ROUTE = "provider_refusal_route"
REFUSAL_COUNTERPART = {"claude": "codex", "codex": "claude"}
CHAT_CHECK_SECONDS = 60
TASK_ENV_HOLD = "TASK_ENV_HOLD=neurohub_pilot_not_admitted"
NEUROHUB_ROUTE_CHANGED = f"{NEUROHUB_ENV_HOLD}: the admitted route changed"
OWN_PROFILE_DAYS = 3       # a lane's status lists auth holds of the logins it launched this recently
PAUSE_DENIAL = ": op_pause"      # note suffix of a launch refused because a pause landed mid-tick
HOLD_RELOG_SECONDS = 1800
# a lane the runtime route holds with one unchanged reason this long is an incident nobody sees in
# the log: one operator alert
ROUTE_HOLD_ALERT_SECONDS = 1800
_EVENTS_LOCK = threading.Lock()
# A review start refused because the card's official route is not verified yet: the router writes that
# route without touching the card's ``updated_at``, so a task hold would sit its full 10 minutes after the
# route is ready (2026-11-16: 32 of 116 review handoffs, ~1.9 h in total). Re-asked at the gate cadence.
ROUTE_PENDING_HOLD = "waits for verified official native route"
# A task hold the gate ties to a wake file: HOLD_WAKE_FILE=<absolute path> and HOLD_WAKE_SIG=<what the
# gate read there before it decided>. The hold is a declared wait on that file: it ends when the file
# reads differently (the router wrote or re-bound the card's route) or the card's ``updated_at`` moves,
# not on the gate cadence (one review card was re-asked 437 times in a day).
# HOLD_WAKE_GUARD_SECONDS only bounds a write the file missed. Without the pair a route-pending hold
# keeps the gate cadence (an older gate).
HOLD_WAKE_GUARD_SECONDS = 7200        # at most 12 asks a day on a wake that never comes
HOLD_WAKE_ABSENT = "absent"             # the signature of a wake file that does not exist (or is empty)
HOLD_WAKE_SIG = re.compile(r"[A-Za-z0-9_.:-]{1,128}")
# A reviewer's SHIP on the head of the card's one open merge request: the runner declares the author's
# ``wait_for on=merge`` itself and the merge gate runs without an author session (2026-11-16: 3.5 h on
# 39 MRs between SHIP and the first gate run, spent starting a session that only declared this wait).
SHIP_MERGE_DECLARED = "review: SHIP on the head; the runner declared the merge wait"
SHIP_PREFIX = "review verdict SHIP by "
SHIP_MERGE_MARK = "ship_merge_wait"     # store mark: the SHIP verdict a runner merge wait was declared (or refused) on
# A hand-back is rechecked between steps while the review settles. Settlement refreshes an expired hint.
SHIP_DUE_RECHECK_SECONDS = 5
SHIP_DUE_TTL_SECONDS = 600
SHIP_DUE_EVENTS = ("task.assigned", "task.updated")     # Mesh events that can carry a hand-back to a lane
SHIP_SHA = re.compile(r"(?:@|\bon\s+)\s*([0-9a-f]{7,64})\b")
MENTION_POLL_SECONDS = 120
MENTION_LOOKBACK = dt.timedelta(hours=6)   # on a fresh start: older unseen mentions are history
# `pin-assignee` keeps a request card with its addressee while it is being worked on. It
# does not exempt the card from review: when the addressee delivers through a merge
# request, the review step still assigns an independent reviewer to it.
MENTION_LABELS = ["mention-request", "pin-assignee", "owner-locked"]
MENTION_CARDS_PER_POLL = 5
MENTION_MAX_FAILS = 5


def make_adapter(agent: AgentConfig) -> Adapter:
    if agent.harness == "acp":
        return ACPAdapter(agent)
    if agent.harness == "codex":
        return CodexAdapter(agent.binary or "codex", agent.args, agent.codex_profile)
    if agent.harness == "kimi":
        return KimiAdapter(agent.binary or "kimi", agent.args)
    if agent.harness == "zcode":
        return ZCodeAdapter(agent.binary or "zcode", agent.args)
    if agent.harness == "agy":
        return AgyAdapter(agent.binary or "agy", agent.args, admission_commands=agent.admission_commands,
                          mcp_allow=agent.mcp_allow)
    if agent.harness in neurohub.HARNESSES:
        return neurohub.NeuroHubAdapter(agent.harness, agent.binary or f"mesh-neurohub-{agent.harness}", agent.args)
    return ClaudeAdapter(agent.binary or "claude", agent.args)


def make_alt_adapter(harness: str, spec: dict) -> Adapter:
    if harness == "codex":
        return CodexAdapter(spec.get("binary") or "codex", list(spec.get("args") or []), spec.get("profile", ""))
    if harness == "claude":
        return ClaudeAdapter(spec.get("binary") or "claude", list(spec.get("args") or []))
    if harness == "kimi":
        return KimiAdapter(spec.get("binary") or "kimi", list(spec.get("args") or []))
    if harness == "zcode":
        return ZCodeAdapter(spec.get("binary") or "zcode", list(spec.get("args") or []))
    if harness == "agy":
        return AgyAdapter(spec.get("binary") or "agy", list(spec.get("args") or []),
                          admission_commands=list(spec.get("admission_commands") or []),
                          mcp_allow=list(spec.get("mcp_allow") or []))
    if harness in neurohub.HARNESSES:
        return neurohub.NeuroHubAdapter(harness, spec.get("binary") or f"mesh-neurohub-{harness}",
                                        list(spec.get("args") or []))
    raise ValueError(f"unknown harness {harness}")


def session_env(extra: dict[str, str]) -> dict[str, str]:
    """Allowlisted environment: the runner's own secrets never reach a session."""
    env = {k: v for k, v in os.environ.items() if k in ENV_PASSTHROUGH or k.startswith("LC_")}
    env.update(extra)
    return env


def agent_env(agent: AgentConfig) -> dict[str, str]:
    return session_env(agent.env)


MERGE_HISTORY = 8
MERGE_ENV_RETRIES = 3
MERGE_FOLLOWS = 5                  # head moves followed by the gate per wait
MERGE_DELEGATE_READS = 5           # unreadable reads of the lead's merge-only card before the author is told
# the note the lead's runner leaves on its merge-only card when the lead may not merge either; the
# author's wait reads it there (a runner note wakes nobody by itself)
LEAD_RIGHTS_NOTE = re.compile(r"^\[runner\] merge gate: ⛔ MERGE RIGHTS (?P<target>[\w.\-/]+![1-9]\d{0,11}) "
                              r"@(?P<sha>[0-9a-f]{64}|[0-9a-f]{40})(?![0-9a-f])")
# the gate under this lane's identity got 404 for the merge request the runner itself reads (GitLab
# answers 404, not 403, for a project the user cannot see): the lane has no access to the project
MERGER_NO_ACCESS = "merger-no-access"
NO_ACCESS_NOTE = "merge gate: ⛔ MERGER NO ACCESS"
MERGE_ONLY_REASON_CHARS = 600      # of the closed merge-only card's last comment quoted to the author


def _requires_release_confirmation(gate: dict) -> bool:
    """Keep pointers to admitted reservations and scoped recovery routes until end confirms them."""
    return (isinstance(gate, dict) and bool(gate.get("RES_ID"))
            and (gate.get("RES_ADMITTED") == "1" or bool(gate.get("RECOVERY_BINDING"))))


# The start gate's admit says the server's slot table refused this card's profile and that it
# recorded an overflow: the card's next reserve takes the next profile of its chain. That next
# reserve is due now, not after the hold and the rest of the tick (a long tick held such a card
# for over five minutes while the next profile had free slots). One more feed per call, never a loop.
# The end of a start attempt whose admit hit a full slot table and was fed again at once on an
# overflow route. Deliberately free of the capacity hold's public wording: a card that starts on
# its overflow route was never held, and the event log must not count it as held.
OVERFLOW_SUPERSEDED = "overflow: slot table full on its profile, fed again on an overflow route"


def overflow_requested(gate: dict | None) -> bool:
    return bool(gate) and gate.get(OVERFLOW_KEY) == "requested"


def route_pending_hold(reason: str) -> bool:
    """The hold ends when the router writes the card's route, a write the card's ``updated_at``
    does not show: such a task hold is re-asked after GATE_HOLD_SECONDS, not TASK_HOLD_SECONDS."""
    return ROUTE_PENDING_HOLD in reason


def hold_wake(gate: dict | None) -> tuple[str, str] | None:
    """(path, signature) when the gate tied its task hold to a wake file; None otherwise (also for a
    relative path or a malformed signature: such a hold keeps its ordinary cadence)."""
    path, sig = (gate or {}).get("HOLD_WAKE_FILE", ""), (gate or {}).get("HOLD_WAKE_SIG", "")
    if not (path and os.path.isabs(path) and "\x00" not in path and HOLD_WAKE_SIG.fullmatch(sig)):
        return None
    return path, sig


def read_hold_wake(path: str) -> str | None:
    """The wake file's signature now: its first line, HOLD_WAKE_ABSENT for a missing or empty file,
    None when it cannot be read (the hold then stands until its guard: an unreadable file is no event)."""
    try:
        with open(path, "rb") as fh:
            head = fh.read(256)
    except FileNotFoundError:
        return HOLD_WAKE_ABSENT
    except OSError:
        return None
    return head.decode("ascii", "replace").strip().split("\n", 1)[0].strip() or HOLD_WAKE_ABSENT


def _turn_number(path: Path) -> int:
    """Turn number of a standard log or a preserved retry log."""
    m = re.search(r"\.turn(\d+)(?:-retry[0-9a-f]{32})?\.", path.name)
    return int(m.group(1)) if m else 0


@dataclasses.dataclass(frozen=True)
class _LimitRelease:
    scope: tuple
    admission: ReleasedAdmission | None
    work_intake_key: str | None


def _strip_retired_admissions(prompt: str) -> str:
    """Remove every earlier scoped-admission paragraph (each ends with a newline) from a prompt."""
    while (i := prompt.find("\n[runner] Scoped admission ")) >= 0:
        j = prompt.find("\n", i + 1)
        prompt = prompt[:i] + (prompt[j:] if j >= 0 else "")
    return prompt


class AgentRunner:
    def __init__(self, cfg: RunnerConfig, agent: AgentConfig, store: Store, mesh: MeshClient | None = None,
                 adapter: Adapter | None = None, gitlab: GitLab | None = None,
                 *, limit_router: LimitRouter | None = None):
        lane_admission.preflight(store, cfg, agent)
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
        self.mesh = mesh or MeshClient(cfg.mesh_url, agent.key, basic_auth=cfg.mesh_basic_auth,
                                       bearer=cfg.extension_token)
        self.mesh.idempotency_keys = cfg.idempotency_keys
        # the Runner's own result writes on a card it holds carry that lock (checkout_fence.py)
        self.mesh.fence_for = self._fence_headers
        self.mesh.on_fence_refused = self._fence_refused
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
        self.alt_adapters = {h: self._launch(make_alt_adapter(h, spec))
                             for h, spec in agent.alt.items() if h != agent.harness}
        self._routed_harness = agent.harness
        self._api_routed = ""                    # the API profile the last env read routed to (api_mode)
        self.gitlab = gitlab
        self.env = agent_env(agent)
        lane_admission.check_env(store, agent.name, self.env)
        # one gate per runner process (Runner shares it); a lone AgentRunner builds its own
        self.memgate = MemoryGate(Thresholds(cfg.memory_hold_free_pct, cfg.memory_release_free_pct,
                                             cfg.memory_hold_swap_mb, cfg.memory_release_swap_mb),
                                  settle_seconds=cfg.host_release_settle_seconds)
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
        return lifecycle.AttemptStateMachine(self.store)

    # ------------------------------------------------------------------ helpers
    def paused(self) -> bool:
        """Operator pause: config ``paused`` or any operation token under <state_dir>/pause.d (see
        op_pause; the old marker <state_dir>/pause/<agent> became the token ``legacy-pause-file`` at start
        and is read only where that failed). Paused agents start and resume nothing; waits are still tracked."""
        return self._name_paused(self.agent)

    def _name_paused(self, agent: AgentConfig) -> bool:
        return (agent.paused or op_pause.any_token(self.cfg.state_dir, agent.name)
                or op_pause.legacy_paused(self.cfg.state_dir, agent.name, self.legacy_pause))

    def emit(self, kind: str, a: Attempt | None = None, **detail) -> None:
        """One JSON line per lifecycle event, for metrics and audits."""
        row = {"at": iso(), "agent": self.agent.name, "kind": kind}
        if a is not None:
            row.update(task=a.task_id, attempt=a.id, turn=a.turns)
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

    def _launch(self, base: Adapter) -> Adapter:
        admission = self.cfg.artifact_peer_admission
        isolated = self.cfg.isolated_operation
        fresh_pane = self._lane_write_policy is not None and (
            (admission is not None and self.agent.name in admission.broker_sockets)
            or (isolated is not None and self.agent.name == isolated.lane)
        )
        return interactive.wrap(base, self.agent.name, self.launch_mode, self.cfg.state_dir,
                                self.cfg.tmux_binary, self.cfg.interactive_max_sessions,
                                background_wait_minutes=self.cfg.background_wait_minutes,
                                memory_floor=(self.cfg.memory_hold_free_pct, self.cfg.memory_hold_swap_mb),
                                write_policy=self._lane_write_policy, tmux_socket=self._lane_tmux_socket,
                                fresh_pane=fresh_pane)

    def reap_interactive(self) -> None:
        """Close interactive sessions nobody will use warm (see interactive.reap). Runs in
        either launch mode: windows left from an interactive period are closed too."""
        if time.monotonic() < self._reap_due:
            return
        self._reap_due = time.monotonic() + interactive.REAP_EVERY_SECONDS
        try:
            closed = interactive.reap(self._tmux, self.store, self.cfg.state_dir, self.agent.name,
                                      self.cfg.interactive_idle_minutes, OPEN, ACTIVE)
        except (OSError, ValueError, subprocess.SubprocessError) as e:
            log.warning("%s: interactive sessions: %s", self.agent.name, e)
            return
        for window, reason in closed:
            log.info("%s: interactive session %s closed: %s", self.agent.name, window[:8], reason)

    def adapter_for(self, harness: str) -> Adapter:
        if harness == self.agent.harness:
            return self.adapter
        got = self.alt_adapters.get(harness)
        if got is None:
            log.warning("%s: harness %s is not configured any more; using %s", self.agent.name, harness,
                        self.agent.harness)
            return self.adapter
        return got

    def _check_lane_admission(self) -> None:
        GateCoordinator.for_runner(self).check_lane_admission()

    def _check_runtime_identity(self, env) -> None:
        GateCoordinator.for_runner(self).check_runtime_identity(env)

    def _fresh_env(self, task_id: str = "", reason: str = "") -> dict[str, str]:
        return GateCoordinator.for_runner(self).fresh_env(task_id, reason)

    def _start_route_back(self, task_id: str) -> None:
        GateCoordinator.for_runner(self).start_route_back(task_id)

    def _start_route_off(self, a: Attempt, harness: str, held: dict) -> bool:
        return GateCoordinator.for_runner(self).start_route_off(a, harness, held)

    def _refusal_route(self, task_id: str) -> str:
        return GateCoordinator.for_runner(self).refusal_route(task_id)

    def _task_route(self, task_id: str) -> str:
        return GateCoordinator.for_runner(self).task_route(task_id)

    def _read_chat_env(self) -> dict[str, str]:
        return GateCoordinator.for_runner(self).read_chat_env()

    def _read_env(self, task_id: str = "", task_harness: str = "",
                  chat_harnesses: list[str] | None = None, reason: str = "") -> dict[str, str]:
        return GateCoordinator.for_runner(self).read_env(task_id, task_harness, chat_harnesses, reason)

    def _route_env(self, env: dict[str, str]) -> tuple[dict[str, str], str, object]:
        return GateCoordinator.for_runner(self).route_env(env)

    def _apply_env(self, env: dict[str, str], task_route: str = "", *, task_id: str = "") -> dict[str, str]:
        return GateCoordinator.for_runner(self).apply_env(env, task_route, task_id=task_id)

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

    @staticmethod
    def _permission_signature(path: str) -> list:
        return GateCoordinator.permission_signature(path)

    def _permission_blocked(self, a: Attempt, what: str) -> bool:
        return GateCoordinator.for_runner(self).permission_blocked(a, what)

    def _guard(self, a: Attempt, what: str, fn) -> None:
        GateCoordinator.for_runner(self).guard(a, what, fn)

    def _restore_refused(self, a: Attempt, e: Exception) -> None:
        WorkspaceCoordinator.for_runner(self).restore_refused(a, e)

    def _restore_succeeded(self, a: Attempt) -> None:
        WorkspaceCoordinator.for_runner(self).restore_succeeded(a)

    def _restore_refusal_rows(self) -> list[dict]:
        return WorkspaceCoordinator.for_runner(self).restore_refusal_rows()

    def _suspend_workspaces(self, a: Attempt, site: str) -> None:
        WorkspaceCoordinator.for_runner(self).suspend_workspaces(a, site)

    def _suspend_refused(self, a: Attempt, site: str, e: Exception) -> None:
        WorkspaceCoordinator.for_runner(self).suspend_refused(a, site, e)

    def _suspend_succeeded(self, a: Attempt) -> None:
        WorkspaceCoordinator.for_runner(self).suspend_succeeded(a)

    def _suspend_refusal_rows(self) -> list[dict]:
        return WorkspaceCoordinator.for_runner(self).suspend_refusal_rows()

    def _step_event(self, a: Attempt, kind: str, detail: str) -> None:
        """Journal a step's failure without failing the tick: the store may be what failed (a locked
        database), and the step's error is already counted and logged. One attempt's step stays
        one attempt's step; every other card of the lane still ticks."""
        try:
            self.store.event(a.id, kind, detail)
        except sqlite3.Error as err:
            log.warning("%s: #%s %s not journaled: %s", self.agent.name, a.task8, kind, err)

    def _notice_retained_lease(self, a: Attempt, what: str, e: Exception) -> None:
        WorkspaceCoordinator.for_runner(self).notice_retained_lease(a, what, e)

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

    def _note_key(self, task_id: str, kind: str) -> str:
        """Key of the next note of ``kind`` on the task that has no attempt and turn to name it:
        the kind and how many such notes were delivered before. Never the note's facts: a diagnosis
        rebuilt with other facts after a restart between send and answer keeps the key of its first
        send, so Mesh replays it instead of posting a second one."""
        seen = self.store.mark(self.agent.name, task_id, "note_seq:" + kind)
        n = int(seen[0]) if seen and seen[0].isdigit() else 0
        return f"{kind}|{task_id}|{n}"

    def _note_delivered(self, task_id: str, kind: str) -> None:
        """Count a delivered note of ``kind``: the next one gets the next key."""
        seen = self.store.mark(self.agent.name, task_id, "note_seq:" + kind)
        n = int(seen[0]) if seen and seen[0].isdigit() else 0
        self.store.mark(self.agent.name, task_id, "note_seq:" + kind, str(n + 1))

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
        return GateCoordinator.for_runner(self).gate_decision_for(task, consume, attempt_id)

    def _turns_of(self, attempt_id: str) -> int:
        return AttemptLifecycle.for_runner(self).turns_of(attempt_id)

    def _launched_since(self, attempt_id: str, base: str) -> bool:
        return AttemptLifecycle.for_runner(self).launched_since(attempt_id, base)

    def _record_launch(self, a: Attempt, resume: bool, delivery: str = "") -> str:
        return AttemptLifecycle.for_runner(self).record_launch(a, resume, delivery)

    OWNERSHIP_LOSS = "ownership_loss"

    def _note_ownership_loss(self, a: Attempt, task: dict | None) -> None:
        WorkspaceCoordinator.for_runner(self).note_ownership_loss(a, task)

    def _previous_workspaces(self, a: Attempt) -> dict[str, str]:
        return WorkspaceCoordinator.for_runner(self).previous_workspaces(a)

    def _ownership_checkpoint_note(self, task_id: str, task: dict, attempt_id: str = "") -> tuple:
        return WorkspaceCoordinator.for_runner(self).ownership_checkpoint_note(task_id, task, attempt_id)

    def _ownership_checkpoints(self, a: Attempt, task: dict) -> list[dict]:
        return WorkspaceCoordinator.for_runner(self).ownership_checkpoints(a, task)

    TURN_CAP_CARRY = "turn_cap_carry"

    def _turn_cap_carry(self, task_id: str, attempt_id: str = "") -> tuple[frozenset[str], dict[str, str]]:
        return WorkspaceCoordinator.for_runner(self).turn_cap_carry(task_id, attempt_id)

    def _workspace_candidate_fits(self, task: dict, mode: str) -> bool:
        return WorkspaceCoordinator.for_runner(self).workspace_candidate_fits(task, mode)

    def _ownership_return_verdict(self, a: Attempt, task: dict) -> tuple[str, str, dict]:
        return WorkspaceCoordinator.for_runner(self).ownership_return_verdict(a, task)

    PARK_PREFIX = "park:"

    @classmethod
    def _park_label(cls, task: dict | None) -> str:
        return GateCoordinator.park_label(task)

    def _park(self, a: Attempt, task: dict, label: str, where: str) -> None:
        GateCoordinator.for_runner(self).park(a, task, label, where)

    def _schedule_hold_reason(self, a: Attempt, task: dict | None, owner_turn: bool = False) -> str:
        return GateCoordinator.for_runner(self).schedule_hold_reason(a, task, owner_turn)

    def _schedule_hold(self, a: Attempt, task: dict, reason: str, where: str) -> None:
        GateCoordinator.for_runner(self).schedule_hold(a, task, reason, where)

    def _handed_back(self, task: dict | None) -> bool:
        return AttemptLifecycle.for_runner(self).handed_back(task)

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
        return iso(now() - dt.timedelta(minutes=2))

    def _release_checkout(self, a: Attempt) -> None:
        WorkspaceCoordinator.for_runner(self).release_checkout(a)

    # ------------------------------------------------------------------ checkout fence
    def _fence(self) -> checkout_fence.FenceDir:
        return WorkspaceCoordinator.for_runner(self).fence()

    def _publish_fence(self, a: Attempt, *, require_revision: bool = False) -> bool:
        return WorkspaceCoordinator.for_runner(self).publish_fence(a, require_revision=require_revision)

    def _withdraw_fence(self, a: Attempt) -> None:
        WorkspaceCoordinator.for_runner(self).withdraw_fence(a)

    def _sweep_fences(self) -> None:
        WorkspaceCoordinator.for_runner(self).sweep_fences()

    def _holding(self, task_id: str) -> Attempt | None:
        return WorkspaceCoordinator.for_runner(self).holding(task_id)

    def _fence_headers(self, task_id: str) -> dict:
        return WorkspaceCoordinator.for_runner(self).fence_headers(task_id)

    def _fence_refused(self, task_id: str, code: str, body) -> None:
        WorkspaceCoordinator.for_runner(self).fence_refused(task_id, code, body)

    def _safe_task(self, task_id: str) -> dict | None:
        try:
            return self._task(task_id)
        except MeshError:
            return None

    def _lock_loss_reason(self, a: Attempt, task: dict | None, body=None) -> str:
        return WorkspaceCoordinator.for_runner(self).lock_loss_reason(a, task, body)

    def _lock_lost(self, a: Attempt, why: str, task: dict | None = None) -> None:
        WorkspaceCoordinator.for_runner(self).lock_lost(a, why, task)

    def _left_to_review(self, a: Attempt, task: dict | None) -> bool:
        return WorkspaceCoordinator.for_runner(self).left_to_review(a, task)

    def _released_by_own_turn(self, a: Attempt) -> str | None:
        return WorkspaceCoordinator.for_runner(self).released_by_own_turn(a)

    def _lock_loss_stop(self, a: Attempt) -> str | None:
        return WorkspaceCoordinator.for_runner(self).lock_loss_stop(a)

    def _fence_refusals(self, a: Attempt) -> list:
        return WorkspaceCoordinator.for_runner(self).fence_refusals(a)

    def _watch_fence(self, a: Attempt) -> None:
        WorkspaceCoordinator.for_runner(self).watch_fence(a)

    # Mesh turn-outcome rows whose command released the caller's checkout in the same step: wait_for,
    # ask_agent and ask_human record a "wait" row, finish_task and hand_off a done/review/handoff row.
    # Only continue_next ("next") keeps the lease.
    MESH_RELEASED_ROWS = frozenset({"wait", "done", "review", "handoff"})

    def _forget_lease_mesh_released(self, a: Attempt, outcome: Outcome | None) -> None:
        WorkspaceCoordinator.for_runner(self).forget_lease_mesh_released(a, outcome)

    @staticmethod
    def _window_mark(value: str, attempt_id: str) -> dict | None:
        return AttemptLifecycle.window_mark(value, attempt_id)

    def _no_outcome_window(self, a: Attempt) -> dt.datetime | None:
        return AttemptLifecycle.for_runner(self).no_outcome_window(a)

    def _close_no_outcome_window(self, a: Attempt) -> None:
        AttemptLifecycle.for_runner(self).close_no_outcome_window(a)

    def _late_outcome(self, a: Attempt, task: dict) -> bool:
        return AttemptLifecycle.for_runner(self).late_outcome(a, task)

    def _send_release(self, task_id: str, lease: dict) -> None:
        WorkspaceCoordinator.for_runner(self).send_release(task_id, lease)

    def _read_pending(self, task_id: str) -> dict | None:
        return WorkspaceCoordinator.for_runner(self).read_pending(task_id)

    def _write_pending(self, task_id: str, data: dict | None) -> None:
        WorkspaceCoordinator.for_runner(self).write_pending(task_id, data)

    def _retry_release(self, task_id: str, pend: dict, forced: bool = False) -> bool:
        return WorkspaceCoordinator.for_runner(self).retry_release(task_id, pend, forced)

    def retry_releases(self) -> None:
        WorkspaceCoordinator.for_runner(self).retry_releases()

    def _pending_checkout(self, a: Attempt) -> tuple[str, str] | None:
        return WorkspaceCoordinator.for_runner(self).pending_checkout(a)

    def _acquire(self, a: Attempt, *, fresh_once: bool = False) -> bool:
        return WorkspaceCoordinator.for_runner(self).acquire(a, fresh_once=fresh_once)

    def _finish(self, a: Attempt, state: str, note: str = "", report: bool = False,
                lock_lost: bool = False, emit: bool = True) -> None:
        AttemptLifecycle.for_runner(self).finish(a, state, note, report, lock_lost, emit)

    def _observe_start(self, a: Attempt, adapter, native_argv: list[str], env: dict) -> None:
        AttemptLifecycle.for_runner(self).observe_start(a, adapter, native_argv, env)

    def _keep_launch_home(self, a: Attempt, env: dict) -> None:
        AttemptLifecycle.for_runner(self).keep_launch_home(a, env)

    def _observed_turn(self, a: Attempt, r: TurnResult) -> tuple[dict, str]:
        return AttemptLifecycle.for_runner(self).observed_turn(a, r)

    @staticmethod
    def _prechange_attestation(a: Attempt, r: TurnResult,
                               observed: tuple[dict, str] | None) -> dict[str, str]:
        return AttemptLifecycle.prechange_attestation(a, r, observed)

    def _sync_profile_runtime(self, a: Attempt, r: TurnResult, observed: tuple[dict, str] | None = None) -> None:
        AttemptLifecycle.for_runner(self).sync_profile_runtime(a, r, observed)

    def _observe_settle(self, a: Attempt, r: TurnResult, observed: tuple[dict, str] | None = None) -> None:
        AttemptLifecycle.for_runner(self).observe_settle(a, r, observed)

    def _report_native_spend(self, a: Attempt, r: TurnResult) -> None:
        AttemptLifecycle.for_runner(self).report_native_spend(a, r)

    def _report_spend(self, a: Attempt, r: TurnResult) -> float | None:
        return AttemptLifecycle.for_runner(self).report_spend(a, r)

    def _turn_fields(self, a: Attempt, r: TurnResult, turn: str, usage: dict) -> dict | None:
        return AttemptLifecycle.for_runner(self).turn_fields(a, r, turn, usage)

    def _completion_line(self, a: Attempt) -> str:
        return AttemptLifecycle.for_runner(self).completion_line(a)

    # ------------------------------------------------------------------ turns
    def _auth_profile_id(self, harness: str, env: dict[str, str]) -> str:
        return GateCoordinator.for_runner(self).auth_profile_id(harness, env)

    def _auth_blocked(self, a: Attempt, env: dict[str, str]) -> str:
        return GateCoordinator.for_runner(self).auth_blocked(a, env)

    def _writer_launch_env(self, a: Attempt, env: dict[str, str],
                           expect: tuple[str, ...]) -> dict[str, str]:
        return AttemptLifecycle.for_runner(self).writer_launch_env(a, env, expect)

    def _launch_ready(self, a: Attempt, env: dict[str, str], expect: tuple[str, ...]) -> bool:
        return GateCoordinator.for_runner(self).launch_ready(a, env, expect)

    def _hold_launch_readiness(self, a, observation, expect):
        return GateCoordinator.for_runner(self).hold_launch_readiness(a, observation, expect)

    def _neurohub_rule_eligible(self, task_id: str, mode: str = "work") -> bool:
        return GateCoordinator.for_runner(self).neurohub_rule_eligible(task_id, mode)

    def _neurohub_work_rule_eligible(self, task_id: str, mode: str,
                                     attempt: Attempt | None = None) -> bool:
        return GateCoordinator.for_runner(self).neurohub_work_rule_eligible(task_id, mode, attempt)

    def _neurohub_work_scope(self, a: Attempt, env: dict) -> bool:
        return GateCoordinator.for_runner(self).neurohub_work_scope(a, env)

    def _neurohub_text_scope(self, a: Attempt, task: dict, env: dict) -> bool:
        return GateCoordinator.for_runner(self).neurohub_text_scope(a, task, env)

    def _workspace_free_candidate(self, task: dict, mode: str) -> bool:
        return GateCoordinator.for_runner(self).workspace_free_candidate(task, mode)

    def _neurohub_route_changed(self, a: Attempt, env: dict) -> bool:
        return GateCoordinator.for_runner(self).neurohub_route_changed(a, env)

    @staticmethod
    def _is_prechange_gate(gate: dict | None) -> bool:
        return GateCoordinator.is_prechange_gate(gate)

    def _remember_prechange_v2_known(self, task_id: str) -> None:
        GateCoordinator.for_runner(self).remember_prechange_v2_known(task_id)

    def _has_durable_prechange_mark(self, task_id: str) -> bool:
        return GateCoordinator.for_runner(self).has_durable_prechange_mark(task_id)

    def _remember_prechange_task(self, task_id: str, profile: str = "", digest: str = "",
                                 harness: str = "", mode: str = "") -> None:
        GateCoordinator.for_runner(self).remember_prechange_task(task_id, profile, digest, harness, mode)

    def _prechange_task_status(self, task_id: str, mode: str = "", *,
                               task: dict | None = None,
                               comments: list[dict] | None = None) -> tuple[str, str]:
        return GateCoordinator.for_runner(self).prechange_task_status(task_id, mode, task=task, comments=comments)

    def _is_prechange_task(self, task_id: str, mode: str = "", *,
                           task: dict | None = None, comments: list[dict] | None = None) -> bool:
        return GateCoordinator.for_runner(self).is_prechange_task(task_id, mode, task=task, comments=comments)

    def _prechange_env_mismatch(self, gate: dict | None, env: dict[str, str] | None, harness: str,
                                *, task_id: str = "", mode: str = "") -> str:
        return GateCoordinator.for_runner(self).prechange_env_mismatch(gate, env, harness, task_id=task_id, mode=mode)

    def _hold_task_env(self, a: Attempt, note: str, expect: tuple[str, ...], *, profile: str = "") -> None:
        GateCoordinator.for_runner(self).hold_task_env(a, note, expect, profile=profile)

    def _spawn(self, a: Attempt, prompt_text: str, resume: bool, expect: tuple[str, ...],
               first_prompt=None, before_spawn=None, env=None, prompt_is_complete=False,
               handoff_guard=None, shared_permit=None, rendezvous_record=None) -> bool:
        return AttemptLifecycle.for_runner(self).spawn(a, prompt_text, resume, expect, first_prompt, before_spawn, env, prompt_is_complete, handoff_guard, shared_permit, rendezvous_record)

    def _spawn_admitted(self, a: Attempt, prompt_text: str, resume: bool, expect: tuple[str, ...],
               first_prompt=None, before_spawn=None, env=None, prompt_is_complete=False,
               handoff_guard=None, shared_permit=None, rendezvous_record=None) -> bool:
        return AttemptLifecycle.for_runner(self).spawn_admitted(a, prompt_text, resume, expect, first_prompt, before_spawn, env, prompt_is_complete, handoff_guard, shared_permit, rendezvous_record)

    # ------------------------------------------------------------------ API mode (api_mode.py)
    def _api_cfg(self) -> api_mode.ApiConfig:
        return GateCoordinator.for_runner(self).api_cfg()

    def _api_ledger(self) -> api_mode.Ledger:
        return GateCoordinator.for_runner(self).api_ledger()

    def _api_route(self, a: Attempt, routed: str):
        return GateCoordinator.for_runner(self).api_route(a, routed)

    def _api_unspent(self, a: Attempt, key: str) -> None:
        GateCoordinator.for_runner(self).api_unspent(a, key)

    def _settle_api(self, a: Attempt, r: TurnResult, base: float | None = None) -> None:
        GateCoordinator.for_runner(self).settle_api(a, r, base)

    def _deny_launch(self, a: Attempt, intent: dict, pending_wait: dict, reason: str, before_spawn=None,
                     hold: bool = True) -> bool:
        return AttemptLifecycle.for_runner(self).deny_launch(a, intent, pending_wait, reason, before_spawn, hold)

    def _auth_hold_attempt(self, a: Attempt, profile: str) -> None:
        GateCoordinator.for_runner(self).auth_hold_attempt(a, profile)

    def _disk_hold_attempt(self, a: Attempt, seconds: float = GATE_HOLD_SECONDS, reason: str = "") -> None:
        GateCoordinator.for_runner(self).disk_hold_attempt(a, seconds, reason)

    def _record_authentication_failure(self, a: Attempt, auth_only: bool, verification: bool = False) -> str:
        return GateCoordinator.for_runner(self).record_authentication_failure(a, auth_only, verification)

    def _outage_paused(self) -> bool:
        return GateCoordinator.for_runner(self).outage_paused()

    def _provider_outage(self, a: Attempt, task: dict, public_error: str, fleet_pause: bool = True) -> None:
        GateCoordinator.for_runner(self).provider_outage(a, task, public_error, fleet_pause)

    def _authentication_failed(self, a: Attempt, profile: str, current_route: bool = False) -> None:
        GateCoordinator.for_runner(self).authentication_failed(a, profile, current_route)

    def _signal_auth_hold(self, a: Attempt, profile: str, routed: bool) -> bool:
        return GateCoordinator.for_runner(self).signal_auth_hold(a, profile, routed)

    def _harness_binary(self, harness: str) -> str:
        return GateCoordinator.for_runner(self).harness_binary(harness)

    def _harness_held(self, a: Attempt, harness: str) -> bool:
        return GateCoordinator.for_runner(self).harness_held(a, harness)

    def _provider_refused(self, a: Attempt, task: dict, category: str) -> None:
        GateCoordinator.for_runner(self).provider_refused(a, task, category)

    def _harness_upgrade_required(self, a: Attempt, task: dict, text: str) -> None:
        GateCoordinator.for_runner(self).harness_upgrade_required(a, task, text)

    def _signal_harness_hold(self, harness: str, held: dict) -> bool:
        return GateCoordinator.for_runner(self).signal_harness_hold(harness, held)

    def _start_fingerprint(self, harness: str, task_id: str) -> str:
        return GateCoordinator.for_runner(self).start_fingerprint(harness, task_id)

    def _start_refusal_held(self, a: Attempt, harness: str) -> bool:
        return GateCoordinator.for_runner(self).start_refusal_held(a, harness)

    def _signal_start_hold(self, harness: str, held: dict, reasons: list[str] | None = None) -> int:
        return GateCoordinator.for_runner(self).signal_start_hold(harness, held, reasons)

    @property
    def merge_enabled(self) -> bool:
        """``WAIT merge:`` needs the configured gate command and a GitLab to read the merge request from."""
        return bool(self.cfg.merge_command) and self.gitlab is not None

    def _default_baseline(self, out: Outcome) -> Outcome:
        return AttemptLifecycle.for_runner(self).default_baseline(out)

    @staticmethod
    def _jobs_baseline_refused(out: Outcome, why: str) -> Outcome:
        return AttemptLifecycle.jobs_baseline_refused(out, why)

    def _read_outcome(self, a: Attempt, result: TurnResult, comments: list[dict]) -> OutcomeRead:
        return AttemptLifecycle.for_runner(self).read_outcome(a, result, comments)

    def _typed_outcome(self, a: Attempt, started: dt.datetime | None, *, prompt_wait: bool = False):
        return AttemptLifecycle.for_runner(self).typed_outcome(a, started, prompt_wait=prompt_wait)

    def _turn_over(self, a: Attempt) -> bool:
        return AttemptLifecycle.for_runner(self).turn_over(a)

    def _progress_signal(self, a: Attempt, started: float) -> watchdog.Signal | None:
        return AttemptLifecycle.for_runner(self).progress_signal(a, started)

    def _watch_progress(self, a: Attempt, started: float) -> None:
        AttemptLifecycle.for_runner(self).watch_progress(a, started)

    def _watchdog_recorded(self, a: Attempt) -> bool:
        return AttemptLifecycle.for_runner(self).watchdog_recorded(a)

    def _close_window(self, a: Attempt) -> None:
        AttemptLifecycle.for_runner(self).close_window(a)

    def _turn_wall_start(self, a: Attempt) -> str:
        return AttemptLifecycle.for_runner(self).turn_wall_start(a)

    def _artifact_peer_producer(self) -> artifact_peer.Producer | None:
        return AttemptLifecycle.for_runner(self).artifact_peer_producer()

    def _needs_peer_lease_expiry(self) -> bool:
        return AttemptLifecycle.for_runner(self).needs_peer_lease_expiry()

    def _revoke_artifact_peer(self, a: Attempt) -> None:
        AttemptLifecycle.for_runner(self).revoke_artifact_peer(a)

    def _kill(self, a: Attempt) -> None:
        AttemptLifecycle.for_runner(self).kill(a)

    def settle(self, a: Attempt, mesh_wait: OutcomeRead | None = None) -> None:
        AttemptLifecycle.for_runner(self).settle(a, mesh_wait)

    def _settle(self, a: Attempt, mesh_wait: OutcomeRead | None = None) -> None:
        AttemptLifecycle.for_runner(self)._settle(a, mesh_wait)

    def _settle_outcome(self, a: Attempt, task: dict, result: TurnResult, comments: list[dict],
                        read: OutcomeRead, late: bool = False) -> None:
        AttemptLifecycle.for_runner(self).settle_outcome(a, task, result, comments, read, late)

    def _defer_outcome_read(self, a: Attempt) -> None:
        AttemptLifecycle.for_runner(self).defer_outcome_read(a)

    def _count_outcome(self, a: Attempt, read: OutcomeRead, outcome: Outcome | None) -> None:
        AttemptLifecycle.for_runner(self).count_outcome(a, read, outcome)

    def outcome_sources(self) -> dict[str, dict[str, int]]:
        return AttemptLifecycle.for_runner(self).outcome_sources()

    @staticmethod
    def _manual_wait_allowed(a: Attempt, task: dict | None, outcome: Outcome) -> bool:
        return AttemptLifecycle.manual_wait_allowed(a, task, outcome)

    def _own_review_resent(self, a: Attempt, outcome: Outcome | None, comments: list[dict]) -> bool:
        return AttemptLifecycle.for_runner(self).own_review_resent(a, outcome, comments)

    def _no_outcome(self, a: Attempt, task: dict, outcome: Outcome | None, late: str = "",
                    seen: str = "") -> None:
        AttemptLifecycle.for_runner(self).no_outcome(a, task, outcome, late, seen)

    def _give_up_no_outcome(self, a: Attempt, task: dict, why: str) -> None:
        # the only give-up whose hold waits for a comment (no cooldown): with nobody above, it starts again
        AttemptLifecycle.for_runner(self).give_up_no_outcome(a, task, why)

    def _already_posted(self, a, body: str) -> bool:
        return AttemptLifecycle.for_runner(self).already_posted(a, body)

    def _recipient_matches(self, handle: str) -> dict:
        return AttemptLifecycle.for_runner(self).recipient_matches(handle)

    def _route_ask(self, a: Attempt, task: dict, outcome: Outcome, wait: dict, at: str) -> str:
        return AttemptLifecycle.for_runner(self).route_ask(a, task, outcome, wait, at)

    def _login_ask_refusal(self, a: Attempt, task: dict, outcome: Outcome) -> str:
        return AttemptLifecycle.for_runner(self).login_ask_refusal(a, task, outcome)

    def _person_ask_redirect(self, task: dict, outcome: Outcome, recipient: dict) -> tuple[str, bool] | None:
        return AttemptLifecycle.for_runner(self).person_ask_redirect(task, outcome, recipient)

    def _ask_to_lead(self, a: Attempt, task: dict, outcome: Outcome, wait: dict, asked_id: str | None,
                     why: str, soft: bool = False) -> bool:
        return AttemptLifecycle.for_runner(self).ask_to_lead(a, task, outcome, wait, asked_id, why, soft)

    def _unserved_typed_ask(self, a: Attempt, task: dict, outcome: Outcome) -> str:
        return AttemptLifecycle.for_runner(self).unserved_typed_ask(a, task, outcome)

    def _invalid_ask(self, a: Attempt, task: dict, handle: str, reason: str) -> str:
        return AttemptLifecycle.for_runner(self).invalid_ask(a, task, handle, reason)

    def _switch_on_auth(self, a: Attempt, profile: str, current_route: bool = False) -> bool:
        return GateCoordinator.for_runner(self).switch_on_auth(a, profile, current_route)

    def _route_limit(self, a: Attempt, limit: dict | None, text) -> bool:
        return GateCoordinator.for_runner(self).route_limit(a, limit, text)

    def _switch_on_limit(self, a: Attempt, limit: dict | None = None) -> bool | None:
        return GateCoordinator.for_runner(self).switch_on_limit(a, limit)

    @staticmethod
    def _limit_prompt_retry_key(intent: object, launched_turn: int) -> str | None:
        return GateCoordinator.limit_prompt_retry_key(intent, launched_turn)

    @staticmethod
    def _limit_scope(a: Attempt) -> tuple:
        return GateCoordinator.limit_scope(a)

    @staticmethod
    def _limit_checkout(a: Attempt) -> tuple:
        return GateCoordinator.limit_checkout(a)

    @staticmethod
    def _limit_admission_binding(a: Attempt, gate: dict) -> tuple | None:
        return GateCoordinator.limit_admission_binding(a, gate)

    def _limit_writer_stopped(self, a: Attempt, proof: _LimitRelease | None) -> bool:
        return GateCoordinator.for_runner(self).limit_writer_stopped(a, proof)

    def _route_limit_in_process(self, a: Attempt, evidence: tuple[tuple[str, str], ...]) -> bool:
        return GateCoordinator.for_runner(self).route_limit_in_process(a, evidence)

    def _hold_unswitched_limit(self, a: Attempt, limit: dict | None, text: str) -> None:
        GateCoordinator.for_runner(self).hold_unswitched_limit(a, limit, text)

    def _end_limit_streak(self, a: Attempt) -> None:
        GateCoordinator.for_runner(self).end_limit_streak(a)

    def _resume_hold_until(self, a: Attempt) -> float:
        return GateCoordinator.for_runner(self).resume_hold_until(a)

    def _note_resume_human_hold(self, a: Attempt, task: dict, reason: str, gate: dict) -> None:
        GateCoordinator.for_runner(self).note_resume_human_hold(a, task, reason, gate)

    @staticmethod
    def _gate_signature(task: dict | None) -> str:
        return GateCoordinator.gate_signature(task)

    def _resume_gate_first(self, a: Attempt, task: dict) -> str:
        return GateCoordinator.for_runner(self).resume_gate_first(a, task)

    def _resume_human_hold(self, a: Attempt, task: dict) -> str:
        return GateCoordinator.for_runner(self).resume_human_hold(a, task)

    def _set_resume_hold(self, a: Attempt, until: float, reason: str = "") -> None:
        GateCoordinator.for_runner(self).set_resume_hold(a, until, reason)

    def _clear_resume_hold(self, attempt_id: str) -> None:
        GateCoordinator.for_runner(self).clear_resume_hold(attempt_id)

    def _resume_holds(self, attempts: list[Attempt]) -> dict[str, str]:
        return GateCoordinator.for_runner(self).resume_holds(attempts)

    @staticmethod
    def _limit_text(log_path: str | None) -> str:
        return GateCoordinator.limit_text(log_path)

    def _record_rate_limit(self, a: Attempt, result: TurnResult) -> None:
        GateCoordinator.for_runner(self).record_rate_limit(a, result)

    def _lead_chain(self, task: dict) -> tuple[list[dict], list[str]]:
        return AttemptLifecycle.for_runner(self).lead_chain(task)

    def _pick_lead(self, task: dict) -> tuple[dict | None, str]:
        return AttemptLifecycle.for_runner(self).pick_lead(task)

    def _lead_has_room(self, lead: dict, runner_name: str) -> bool:
        return AttemptLifecycle.for_runner(self).lead_has_room(lead, runner_name)

    def _handed(self, task_id: str) -> None:
        AttemptLifecycle.for_runner(self).handed(task_id)

    # ---------------------------------------------------- caps: back to the queue, restart on input
    def _cap_wait(self, task_id: str) -> dict | None:
        return GateCoordinator.for_runner(self).cap_wait(task_id)

    def _cap_day_rolled(self, task: dict, rec: dict) -> bool:
        return GateCoordinator.for_runner(self).cap_day_rolled(task, rec)

    def _input_fingerprint(self, task: dict) -> dict:
        return GateCoordinator.for_runner(self).input_fingerprint(task)

    def _keep_handback_wait(self, a: Attempt, result: TurnResult) -> None:
        AttemptLifecycle.for_runner(self).keep_handback_wait(a, result)

    def _handback_wait(self, task_id: str) -> dict | None:
        return AttemptLifecycle.for_runner(self).handback_wait(task_id)

    def _declared_vcs_wait(self, a: Attempt | None, task_id: str = "") -> dict | None:
        return GateCoordinator.for_runner(self).declared_vcs_wait(a, task_id)

    def _merge_cap_event(self, wait: dict) -> str:
        """Event text for a declared ``merge`` wait of a capped task."""
        return MergeCoordinator.for_runner(self).merge_cap_event(wait)

    def _declared_wait_event(self, task: dict, wait: dict) -> str:
        """Event text when the declared pipeline / merge request wait is satisfied now, else ''."""
        return WakeDispatcher.for_runner(self).declared_wait_event(task, wait)

    def _cap_wake_reason(self, task: dict, rec: dict, current: dict) -> str:
        return GateCoordinator.for_runner(self).cap_wake_reason(task, rec, current)

    def _inputs_changed(self, task: dict, rec: dict) -> bool:
        return GateCoordinator.for_runner(self).inputs_changed(task, rec)

    def _backoff_on_input(self, task: dict, until: float) -> None:
        GateCoordinator.for_runner(self).backoff_on_input(task, until)

    def _backoff_lifted(self, task: dict) -> bool:
        return GateCoordinator.for_runner(self).backoff_lifted(task)

    def _same_pool(self, other: AgentConfig) -> bool:
        return AttemptLifecycle.for_runner(self).same_pool(other)

    def _serving_lanes(self, agent_id: str) -> list | None:
        return AttemptLifecycle.for_runner(self).serving_lanes(agent_id)

    def _lanes_in_workspace(self) -> list[str]:
        return AttemptLifecycle.for_runner(self).lanes_in_workspace()

    def _no_lane_reason(self) -> str:
        return AttemptLifecycle.for_runner(self).no_lane_reason()

    def _unavailable(self, name: str, agent_id: str = "") -> str:
        return AttemptLifecycle.for_runner(self).unavailable(name, agent_id)

    def _free_peer(self, task: dict) -> tuple[AgentConfig, dict] | None:
        return AttemptLifecycle.for_runner(self).free_peer(task)

    def _cap_wait_of(self, agent: str, task_id: str) -> bool:
        return GateCoordinator.for_runner(self).cap_wait_of(agent, task_id)

    def _requeue_on_event(self, task: dict, kind: str, banner: str, why: str, a: Attempt | None = None,
                          fp: dict | None = None, keep_lane: bool = False) -> bool:
        return GateCoordinator.for_runner(self).requeue_on_event(task, kind, banner, why, a, fp, keep_lane)

    def _back_to_todo(self, task: dict) -> bool:
        return GateCoordinator.for_runner(self).back_to_todo(task)

    def _keep_until_tomorrow(self, task_id: str, text: str, kind: str = "start cap") -> None:
        GateCoordinator.for_runner(self).keep_until_tomorrow(task_id, text, kind)

    def _budget_spent(self, a: Attempt) -> bool:
        return GateCoordinator.for_runner(self).budget_spent(a)

    def _work_digest(self, a: Attempt) -> str:
        return AttemptLifecycle.for_runner(self).work_digest(a)

    def _over_budget(self, a: Attempt, task: dict, idle_exempt: bool = False) -> bool:
        return GateCoordinator.for_runner(self).over_budget(a, task, idle_exempt)

    def _own_turn_comments(self, a: Attempt, comments: list[dict]) -> list[str]:
        return AttemptLifecycle.for_runner(self).own_turn_comments(a, comments)

    @staticmethod
    def _comment_gist(text: str) -> str:
        return AttemptLifecycle.comment_gist(text)

    @staticmethod
    def _loop_signature(outcome: Outcome) -> str:
        return AttemptLifecycle.loop_signature(outcome)

    def _loop_guard(self, a: Attempt, task: dict | None, outcome: Outcome, comments: list[dict],
                    end_digest: str, bounced: bool = False) -> bool:
        return AttemptLifecycle.for_runner(self).loop_guard(a, task, outcome, comments, end_digest, bounced)

    # The overheated session the next launch must not resume (durable across Runner restarts).
    CONTEXT_ROTATE_MARK = "context_rotate"

    def _context_rotate_limit(self, harness: str) -> int:
        return AttemptLifecycle.for_runner(self).context_rotate_limit(harness)

    def _note_context_overheat(self, a: Attempt, result: TurnResult) -> None:
        AttemptLifecycle.for_runner(self).note_context_overheat(a, result)

    def _context_overheated(self, a: Attempt) -> dict:
        return AttemptLifecycle.for_runner(self).context_overheated(a)

    def _over_compaction_cap(self, a: Attempt, task: dict | None, new: int) -> bool:
        return AttemptLifecycle.for_runner(self).over_compaction_cap(a, task, new)

    def _start_cap_stale(self, task: dict) -> bool:
        return GateCoordinator.for_runner(self).start_cap_stale(task)

    def _start_news(self, task: dict) -> str:
        return GateCoordinator.for_runner(self).start_news(task)

    def _blocker_closed_since(self, tid: str, since: dt.datetime) -> str:
        return GateCoordinator.for_runner(self).blocker_closed_since(tid, since)

    def _fingerprint_or_none(self, task: dict) -> dict | None:
        return GateCoordinator.for_runner(self).fingerprint_or_none(task)

    def _start_cap(self, task: dict, cap: int, fp: dict | None = None) -> None:
        GateCoordinator.for_runner(self).start_cap(task, cap, fp)

    def _cap_at_resume(self, a: Attempt) -> bool:
        return GateCoordinator.for_runner(self).cap_at_resume(a)

    def _turn_cap(self, a: Attempt, task: dict | None) -> None:
        GateCoordinator.for_runner(self).turn_cap(a, task)

    def _correction_hold(self, a: Attempt, task: dict | None, why: str) -> None:
        AttemptLifecycle.for_runner(self).correction_hold(a, task, why)

    def _give_up(self, a: Attempt, task: dict | None, why: str, refeed: bool = False) -> None:
        AttemptLifecycle.for_runner(self).give_up(a, task, why, refeed)

    def _hand_up(self, a: Attempt, task: dict | None, banner: str, why: str, short: str,
                 refeed: bool = False) -> None:
        AttemptLifecycle.for_runner(self).hand_up(a, task, banner, why, short, refeed)

    def _refeed_gave_up(self, a: Attempt, task: dict, banner: str, why: str) -> bool:
        return AttemptLifecycle.for_runner(self).refeed_gave_up(a, task, banner, why)

    def _to_todo(self, a: Attempt, task: dict | None, always: bool = False, expect_assignee: str = "") -> None:
        AttemptLifecycle.for_runner(self).to_todo(a, task, always, expect_assignee)

    def _guarded_todo(self, tid: str, snapshot: dict, assignee: str, label: str) -> bool:
        return AttemptLifecycle.for_runner(self).guarded_todo(tid, snapshot, assignee, label)

    # ------------------------------------------------------------------ phases
    def heartbeat(self) -> None:
        AttemptLifecycle.for_runner(self).heartbeat()

    def _beat(self, a: Attempt) -> None:
        AttemptLifecycle.for_runner(self).beat(a)

    def _card_closed(self, a: Attempt) -> bool | None:
        return AttemptLifecycle.for_runner(self).card_closed(a)

    def _start_refused_unsent(self, a: Attempt, intent: dict) -> bool:
        return AttemptLifecycle.for_runner(self).start_refused_unsent(a, intent)

    def _headless_quota_unbound(self, a: Attempt, intent: dict, result: TurnResult | None = None) -> bool:
        return AttemptLifecycle.for_runner(self).headless_quota_unbound(a, intent, result)

    @staticmethod
    def _start_refusal_text(path: Path, result: TurnResult, typed_first: bool = False) -> str:
        return AttemptLifecycle.start_refusal_text(path, result, typed_first)

    def _headless_start_refused(self, a: Attempt, journal: dict, path: Path, events: list[dict],
                                result: TurnResult) -> bool:
        return AttemptLifecycle.for_runner(self).headless_start_refused(a, journal, path, events, result)

    def _end_after_start_refusals(self, a: Attempt, intent: dict) -> bool:
        return AttemptLifecycle.for_runner(self).end_after_start_refusals(a, intent)

    def _end_before_paste_busy(self, a: Attempt, intent: dict) -> None:
        AttemptLifecycle.for_runner(self).end_before_paste_busy(a, intent)

    def _recover_headless_prompt(self, a: Attempt, intent: dict) -> str:
        return AttemptLifecycle.for_runner(self).recover_headless_prompt(a, intent)

    @staticmethod
    def _neurohub_unsent(adapter: Adapter, events: list[dict], result: TurnResult, journal: dict,
                         *, recovery: bool = False) -> str:
        return AttemptLifecycle.neurohub_unsent(adapter, events, result, journal, recovery=recovery)

    def _headless_verdict(self, a: Attempt, intent: dict, *, require_provider_ok=False) -> tuple[str, str]:
        return AttemptLifecycle.for_runner(self).headless_verdict(a, intent, require_provider_ok=require_provider_ok)

    def _prompt_wait_outcome(self, a: Attempt) -> OutcomeRead | None:
        return AttemptLifecycle.for_runner(self).prompt_wait_outcome(a)

    def _consume_prompt_intent(self, a: Attempt, intent: dict, *, native_ack: bool = True) -> bool:
        return AttemptLifecycle.for_runner(self).consume_prompt_intent(a, intent, native_ack=native_ack)

    def _reconcile_interactive_prompt(self, a: Attempt, *, settle_mesh_wait: bool = False) -> bool:
        return AttemptLifecycle.for_runner(self).reconcile_interactive_prompt(a, settle_mesh_wait=settle_mesh_wait)

    def _end_after_own_lock_stop(self, a: Attempt, intent: dict, resolution: str) -> bool:
        return AttemptLifecycle.for_runner(self).end_after_own_lock_stop(a, intent, resolution)

    OWN_CUTS = ("turn exceeded ", "turn watchdog: ")

    def _own_cut(self, a: Attempt) -> str | None:
        return AttemptLifecycle.for_runner(self).own_cut(a)

    def _end_after_own_cut(self, a: Attempt, intent: dict, resolution: str) -> bool:
        return AttemptLifecycle.for_runner(self).end_after_own_cut(a, intent, resolution)

    def _recover_restored_unsent_scope(self, a: Attempt) -> bool:
        return AttemptLifecycle.for_runner(self).recover_restored_unsent_scope(a)

    def _restored_unsent_ready(self, a: Attempt) -> bool:
        return AttemptLifecycle.for_runner(self).restored_unsent_ready(a)

    def _delivery_recheck_request(self, request: dict) -> str:
        return AttemptLifecycle.for_runner(self).delivery_recheck_request(request)

    def _retire_proven_unsent_intent(self, a: Attempt) -> bool:
        return AttemptLifecycle.for_runner(self).retire_proven_unsent_intent(a)

    def _retire_proven_delivered_intent(self, a: Attempt) -> bool:
        return AttemptLifecycle.for_runner(self).retire_proven_delivered_intent(a)

    def _retire_terminal_intent(self, a: Attempt) -> bool:
        return AttemptLifecycle.for_runner(self).retire_terminal_intent(a)

    def _operator_resolution(self, a: Attempt) -> None:
        AttemptLifecycle.for_runner(self).operator_resolution(a)

    def _end_unknown(self, a: Attempt, reason: str, event: str, note: str) -> bool:
        return AttemptLifecycle.for_runner(self).end_unknown(a, reason, event, note)

    def _turn_gone(self, a: Attempt) -> bool:
        return AttemptLifecycle.for_runner(self).turn_gone(a)

    def _unknown_alert(self, a: Attempt, intent: dict, resolution: str, taken: bool = False) -> None:
        AttemptLifecycle.for_runner(self).unknown_alert(a, intent, resolution, taken)

    def _quiet_resolution(self, a: Attempt) -> None:
        AttemptLifecycle.for_runner(self).quiet_resolution(a)

    def settle_terminal_intents(self) -> None:
        AttemptLifecycle.for_runner(self).settle_terminal_intents()

    def settle_finished(self) -> None:
        AttemptLifecycle.for_runner(self).settle_finished()

    def _settle_attempt(self, a: Attempt) -> None:
        AttemptLifecycle.for_runner(self).settle_attempt(a)

    def _turn_ended(self, a: Attempt) -> bool:
        return AttemptLifecycle.for_runner(self).turn_ended(a)

    def _settles_on_its_ack(self, a: Attempt) -> bool:
        return AttemptLifecycle.for_runner(self).settles_on_its_ack(a)

    def _prompt_acked(self, intent: dict) -> bool:
        return AttemptLifecycle.for_runner(self).prompt_acked(intent)

    def _release_ended(self, fresh: bool = False) -> list[str]:
        return AttemptLifecycle.for_runner(self).release_ended(fresh)

    def _return_gate(self, a: Attempt) -> None:
        AttemptLifecycle.for_runner(self).return_gate(a)

    def _release_ended_pass(self, fresh: bool) -> None:
        AttemptLifecycle.for_runner(self).release_ended_pass(fresh)

    def _between_repos(self) -> None:
        AttemptLifecycle.for_runner(self).between_repos()

    def _between(self, step: bool = False) -> None:
        AttemptLifecycle.for_runner(self).between(step)

    def _chat_between(self) -> None:
        AttemptLifecycle.for_runner(self).chat_between()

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
        floor = self.store.mark(self.agent.name, "_mentions", "floor")
        if not floor or not floor[0]:
            self.store.mark(self.agent.name, "_mentions", "floor", iso(now() - MENTION_LOOKBACK))
            floor = self.store.mark(self.agent.name, "_mentions", "floor")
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
            key = f"_mention:{cid}"
            try:
                done = self.store.mark(self.agent.name, key, "state")
                if not (done and done[0]) and str(m.get("extracted_at") or "") >= floor[0]:
                    if made >= MENTION_CARDS_PER_POLL:
                        break                  # the rest next poll; the server keeps them unseen
                    if self._mention(m):
                        made += 1
                    self.store.mark(self.agent.name, key, "state", "handled")
                self.mesh.mention_seen(cid)
            except Exception as e:             # one bad row never blocks the others
                fails = self._mention_fails.get(cid, 0) + 1
                self._mention_fails[cid] = fails
                log.warning("%s: mention %s on #%s (%s/%s): %s", self.agent.name, cid[:8],
                            str(m.get("task_id"))[:8], fails, MENTION_MAX_FAILS, e)
                if fails >= MENTION_MAX_FAILS:
                    self.store.mark(self.agent.name, key, "state", "gave-up")

    def _mention(self, m: dict, desk_fallback: bool = False, *, replay: bool = False) -> bool:
        """Deliver a substantive address through the desk, retaining a card fallback for real work."""
        body = str(m.get("comment_body") or "")
        slug = str(m.get("mentioned_slug") or self.agent.name).lstrip("@")
        author = str(m.get("author_id") or "")
        if author == self.agent_id or body.startswith("[runner") or not addressed(body, slug):
            return False
        tid = str(m.get("task_id") or "")
        task = self._task(tid) if tid else None
        if not task or task.get("assignee_id") == self.agent_id or not task.get("project_id"):
            return False
        assignee = task.get("assignee_id") or (task.get("assignee") or {}).get("id")
        refusal = bool(author) and author == assignee and repo_requirements.access_handoff_to(body, slug)
        if not refusal and not mention_request(body, slug):
            return False
        # The feed has no provenance. Inspect the original comment: census programs use agent keys too.
        source = next((c for c in self.mesh.comments_all(tid) if c.get("id") == m.get("comment_id")), None)
        if source is None:
            raise MeshError(0, "mention source comment is not readable")
        if replay and (source.get("body") != body or source.get("author_id") != author):
            return False
        if not refusal and (automation_comment(source) or not mention_request(body, slug)):
            return False
        # Already part of the conversation on that task (this agent commented there in the
        # last day): the reply reaches it as an answer to its own ask, not as a new ask.
        # Without this, "@A done" on a third party's task would bounce cards between agents.
        # A program writing under the agent's key (a runner note, a census digest) asked
        # nothing, so nothing reaches the agent as an answer: that comment does not count.
        # A repository-access refusal is a new request from the refusing lane's runner, never a
        # reply: it is filed even when the contact just answered on that card. Its text alone
        # proves nothing (anyone can type it); a runner only starts, and so only refuses, a card
        # assigned to its lane, so the refusal counts only when Mesh names the card's assignee
        # as the comment's author. A third party's "@A done" in that shape keeps the rule.
        # A former owner is no guest in that conversation: the card's author handed it to a reviewer
        # or another lane, and its own reports there ("Result: review") are its work, not a reply
        # in someone else's thread. A lead's or a reviewer's "@author do X" on that card is a new
        # directive that wakes nobody else, since the author neither holds nor waits on the card; the
        # rule dropped it (a lead's directive to the author, six seconds after the card went
        # to its reviewer). Ownership is this lane's own work attempt on the card
        # in the runner's store; a past review turn is not ownership, the runner re-assigns reviewers.
        recent = now() - dt.timedelta(hours=24)
        owner = not refusal and any(a.agent == self.agent.name and a.mode == "work"
                                    for a in self.store.on_task(tid))
        if refusal:
            log.info("%s: mention by %s on #%s is a repository access refusal: filed whatever the "
                     "conversation", self.agent.name, m.get("author_name") or "someone", tid[:8])
        elif owner:
            log.info("%s: mention by %s on #%s is addressed to its former owner: filed whatever the "
                     "conversation", self.agent.name, m.get("author_name") or "someone", tid[:8])
        for c in ([] if refusal or owner or desk_fallback or replay else self._comments(tid)):
            if automation_comment(c):
                continue
            at = parse_time(c.get("created_at"))
            cauthor = c.get("author_id") or (c.get("author") or {}).get("id")
            if cauthor == self.agent_id and at and at > recent:
                log.info("%s: mention by %s on #%s not filed: already in the conversation there "
                         "(own comment %s)", self.agent.name, m.get("author_name") or "someone", tid[:8],
                         str(c.get("id") or "")[:8])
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
            self.store.mark(self.agent.name, "_mention:" + m["comment_id"], "replay_task", created["id"])
        log.info("%s: mention by %s on #%s → request #%s", self.agent.name, who, tid[:8],
                 str(created.get("id", ""))[:8])
        return True

    def _cap_observation(self, task_id: str) -> Attempt | None:
        return GateCoordinator.for_runner(self).cap_observation(task_id)

    def _check_cap_event(self, a: Attempt) -> None:
        GateCoordinator.for_runner(self).check_cap_event(a)

    def _cap_instruction_override(self, task: dict, a: Attempt) -> tuple[str, str, str] | None:
        return GateCoordinator.for_runner(self).cap_instruction_override(task, a)

    def check_wakes(self) -> None:
        WakeDispatcher.for_runner(self).check_wakes()

    def _suspend_waiting(self, a: Attempt, *, requested: bool = False) -> None:
        # This pending delivery is bound to the verified restored paths. A
        # second checkpoint generation before its ACK would erase that binding.
        WorkspaceCoordinator.for_runner(self).suspend_waiting(a, requested=requested)

    def _suspend_metadata(self, a: Attempt) -> dict:
        return WorkspaceCoordinator.for_runner(self).suspend_metadata(a)

    def _umbrella_waits(self, a: Attempt) -> bool:
        return WorkspaceCoordinator.for_runner(self).umbrella_waits(a)

    @staticmethod
    def _wait_frees_workspace(wait: dict, threshold_minutes: float) -> bool:
        return WorkspaceCoordinator.wait_frees_workspace(wait, threshold_minutes)

    def _suspend_held_ready(self, a: Attempt) -> None:
        WorkspaceCoordinator.for_runner(self).suspend_held_ready(a)

    ADMISSION_NOTICE = "repo_admission_notice"

    def _admission_drift(self, repo_name: str, *, local=False):
        return WorkspaceCoordinator.for_runner(self).admission_drift(repo_name, local=local)

    def _repo_admission_request(self, request: dict) -> str | dict:
        return WorkspaceCoordinator.for_runner(self).repo_admission_request(request)

    def _admission_notice(self, a: Attempt, *, reissued: dict[str, str] | None = None) -> str:
        return WorkspaceCoordinator.for_runner(self).admission_notice(a, reissued=reissued)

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
        if a.pid and group_alive(a.pid, a.stamp):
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
        return AttemptLifecycle.for_runner(self).runtime_rendezvous_request(request)

    def _rendezvous_context(self, a: Attempt) -> str:
        # Correlation only. The independent host observer proves the executable,
        # profile, effective guard and credential scope against its own pins.
        return AttemptLifecycle.for_runner(self).rendezvous_context(a)

    def _rendezvous_fresh(self, a: Attempt, record: dict) -> bool:
        return AttemptLifecycle.for_runner(self).rendezvous_fresh(a, record)

    def _rendezvous_prompt(self, record: dict) -> tuple[dict, str]:
        return AttemptLifecycle.for_runner(self).rendezvous_prompt(record)

    def _settle_rendezvous(self, a: Attempt, *, cancelled=False) -> bool:
        return AttemptLifecycle.for_runner(self).settle_rendezvous(a, cancelled=cancelled)

    def _maintain_rendezvous(self) -> None:
        AttemptLifecycle.for_runner(self).maintain_rendezvous()

    def _workspace_request(self, request: dict) -> str:
        return WorkspaceCoordinator.for_runner(self).workspace_request(request)

    def _gmail_reader(self):
        return WakeDispatcher.for_runner(self).gmail_reader()

    def _gmail_registration(self, a: Attempt, outcome: Outcome) -> dict | None:
        return WakeDispatcher.for_runner(self).gmail_registration(a, outcome)

    def _scan_gmail(self) -> None:
        WakeDispatcher.for_runner(self).scan_gmail()

    def _wake_gmail(self, a: Attempt, task: dict) -> None:
        WakeDispatcher.for_runner(self).wake_gmail(a, task)

    def _wake_registered_on_address(self, a: Attempt, task: dict) -> None:
        WakeDispatcher.for_runner(self).wake_registered_on_address(a, task)

    def _recovery_registration(self, a: Attempt, outcome: Outcome) -> dict | None:
        return WakeDispatcher.for_runner(self).recovery_registration(a, outcome)

    def _scan_recovery(self) -> None:
        WakeDispatcher.for_runner(self).scan_recovery()

    def _wake_recovery(self, a: Attempt, task: dict) -> None:
        WakeDispatcher.for_runner(self).wake_recovery(a, task)

    def _wake_superseded(self, a: Attempt, task: dict, reg_id: str, sup: dict) -> None:
        WakeDispatcher.for_runner(self).wake_superseded(a, task, reg_id, sup)

    def _stall_registration(self, a: Attempt, outcome: Outcome) -> dict | None:
        return WakeDispatcher.for_runner(self).stall_registration(a, outcome)

    def _stall_consumed_by_next(self, a: Attempt) -> None:
        WakeDispatcher.for_runner(self).stall_consumed_by_next(a)

    def _scan_stall(self) -> None:
        WakeDispatcher.for_runner(self).scan_stall()

    def _wake_stall(self, a: Attempt, task: dict) -> None:
        WakeDispatcher.for_runner(self).wake_stall(a, task)

    def _lifecycle_registration(self, a: Attempt, outcome: Outcome) -> dict | None:
        return WakeDispatcher.for_runner(self).lifecycle_registration(a, outcome)

    def _scan_lifecycle(self) -> None:
        WakeDispatcher.for_runner(self).scan_lifecycle()

    def _wake_lifecycle(self, a: Attempt, task: dict) -> None:
        WakeDispatcher.for_runner(self).wake_lifecycle(a, task)

    def _wake_queue(self, a: Attempt, task: dict) -> None:
        WakeDispatcher.for_runner(self).wake_queue(a, task)

    def _first_move(self, a: Attempt, task: dict, req: dict, pending: dict, current_time: float) -> None:
        WakeDispatcher.for_runner(self).first_move(a, task, req, pending, current_time)

    def _reconcile_card_wait(self, a: Attempt, task: dict, comments: list[dict]) -> bool:
        return WakeDispatcher.for_runner(self).reconcile_card_wait(a, task, comments)

    def _wake_removed_card_edge(self, a: Attempt, task: dict) -> bool:
        return WakeDispatcher.for_runner(self).wake_removed_card_edge(a, task)

    def _wake_satisfied_card_edge(self, a: Attempt, task: dict) -> bool:
        return WakeDispatcher.for_runner(self).wake_satisfied_card_edge(a, task)

    def _wake_prep_generation(self, a: Attempt, task: dict, comments: list[dict]) -> bool:
        return WakeDispatcher.for_runner(self).wake_prep_generation(a, task, comments)

    def _maintenance_held(self, a: Attempt) -> bool:
        """An open maintenance window closes wake, suspend, resume and admission of this attempt."""
        return maintenance.held(self.store, attempt=a.id) is not None

    def _wake_budgeted(self, a: Attempt) -> None:
        WakeDispatcher.for_runner(self).wake_budgeted(a)

    # A wait whose every check fails to read is not observed at all: after this many failures in a row
    # spanning at least this long, its owner is woken with the cause instead of parking for good.
    WAKE_READ_FAILURES = 3
    WAKE_READ_FAILURE_SPAN = dt.timedelta(hours=6)
    READ_FAILURES = "wake_read_failures"

    def _wake_observed(self, a: Attempt) -> None:
        WakeDispatcher.for_runner(self).wake_observed(a)

    def _read_failure_state(self, a: Attempt) -> dict:
        return WakeDispatcher.for_runner(self).read_failure_state(a)

    def _clear_read_failures(self, a: Attempt) -> None:
        WakeDispatcher.for_runner(self).clear_read_failures(a)

    def _count_read_failure(self, a: Attempt, cause: str) -> None:
        WakeDispatcher.for_runner(self).count_read_failure(a, cause)

    # ------------------------------------------------------------ Mesh wait resolution
    # The pending resolve of a Mesh wait (JSON: attempt, wait, resolution, cause, tries), per task; and the
    # id of the last wait resolved (or given up on), so the same wait is never sent twice.
    WAIT_RESOLVE = "mesh_wait_resolve"
    WAIT_RESOLVED = "mesh_wait_resolved"
    WAIT_RESOLVE_TRIES = 3

    def _resolve_left_wait(self, attempt_id: str, wait_id: str, met_before: tuple[str, str] | None) -> None:
        WakeDispatcher.for_runner(self).resolve_left_wait(attempt_id, wait_id, met_before)

    def _queue_wait_resolve(self, a: Attempt, wait_id: str, resolution: str, cause: str) -> None:
        WakeDispatcher.for_runner(self).queue_wait_resolve(a, wait_id, resolution, cause)

    @staticmethod
    def _wait_resolve_record(raw: str | None) -> dict | None:
        return WakeDispatcher.wait_resolve_record(raw)

    def _retry_wait_resolves(self) -> None:
        WakeDispatcher.for_runner(self).retry_wait_resolves()

    def _settle_wait_resolve(self, a: Attempt, wait_id: str) -> bool:
        return WakeDispatcher.for_runner(self).settle_wait_resolve(a, wait_id)

    def _send_wait_resolve(self, task_id: str, pending: dict) -> None:
        WakeDispatcher.for_runner(self).send_wait_resolve(task_id, pending)

    def _wake_native(self, a: Attempt, task: dict) -> None:
        WakeDispatcher.for_runner(self).wake_native(a, task)

    def _hold_native(self, a: Attempt, reason: str) -> None:
        WakeDispatcher.for_runner(self).hold_native(a, reason)

    def _settle_native(self, a: Attempt, task: dict) -> bool:
        return WakeDispatcher.for_runner(self).settle_native(a, task)

    def _native_rebind_request(self, request: dict) -> str:
        return WakeDispatcher.for_runner(self).native_rebind_request(request)

    def _reject_quota_time_wait(self, a: Attempt, task: dict) -> None:
        WakeDispatcher.for_runner(self).reject_quota_time_wait(a, task)

    def _end_time_wait(self, a: Attempt, task: dict, guidance: str, *, why: str, flag: str, event: str) -> None:
        WakeDispatcher.for_runner(self).end_time_wait(a, task, guidance, why=why, flag=flag, event=event)

    def _open_mr_time_wait(self, task: dict, link_count_fresh: bool = False) -> str:
        return WakeDispatcher.for_runner(self).open_mr_time_wait(task, link_count_fresh=link_count_fresh)

    def _persisted_open_mr_refusal(self, a: Attempt, task: dict) -> str:
        return WakeDispatcher.for_runner(self).persisted_open_mr_refusal(a, task)

    def _wake_server_card(self, a: Attempt, task: dict) -> None:
        WakeDispatcher.for_runner(self).wake_server_card(a, task)

    def _wake_one(self, a: Attempt) -> None:
        WakeDispatcher.for_runner(self).wake_one(a)

    def _wake_held_card(self, a: Attempt, task: dict, expected_wait: dict, wait: dict, event: str,
                        cycle_sig: str | None) -> None:
        WakeDispatcher.for_runner(self).wake_held_card(a, task, expected_wait, wait, event, cycle_sig)

    def _end_on_wake(self, a: Attempt, wait: dict, why: str) -> None:
        WakeDispatcher.for_runner(self).end_on_wake(a, wait, why)

    PARKED_CHECK_TRIES = 3

    def _parked_dead_wait(self, a: Attempt, wait: dict) -> str:
        return WakeDispatcher.for_runner(self).parked_dead_wait(a, wait)

    def _classify_person_ask(self, wait: dict) -> None:
        WakeDispatcher.for_runner(self).classify_person_ask(wait)

    def _record_suppressed_wake(self, a: Attempt, negative: dict) -> None:
        WakeDispatcher.for_runner(self).record_suppressed_wake(a, negative)

    # ------------------------------------------------------------ merge waits
    def _merge_event(self, a: Attempt, wait: dict) -> str:
        return MergeCoordinator.for_runner(self).merge_event(a, wait)

    @staticmethod
    def _merge_tail(result: tuple[int, str] | None) -> str:
        return MergeCoordinator.merge_tail(result)

    def _merge_obs(self, mr: dict, pipeline: str | None, prev: dict | None = None) -> dict:
        return MergeCoordinator.for_runner(self).merge_obs(mr, pipeline, prev)

    def _merge_result(self, a: Attempt, wait: dict, m: dict, mr: dict, result: tuple[int, str]) -> str:
        return MergeCoordinator.for_runner(self).merge_result(a, wait, m, mr, result)

    def _merge_no_access(self, a: Attempt, wait: dict, m: dict, result: tuple[int, str]) -> str:
        return MergeCoordinator.for_runner(self).merge_no_access(a, wait, m, result)

    def _merge_only_closed(self, card: str, lane: str, target: str, t: dict | None = None) -> tuple[str, str]:
        return MergeCoordinator.for_runner(self).merge_only_closed(card, lane, target, t)

    def _merge_to_lead(self, a: Attempt, wait: dict, m: dict, result: tuple[int, str]) -> str:
        return MergeCoordinator.for_runner(self).merge_to_lead(a, wait, m, result)

    def _merge_only_card(self, task: dict, req: dict, lead_id: str) -> str:
        return MergeCoordinator.for_runner(self).merge_only_card(task, req, lead_id)

    def _merge_delegated(self, a: Attempt, wait: dict, m: dict) -> str:
        return MergeCoordinator.for_runner(self).merge_delegated(a, wait, m)

    def _merge_start(self, a: Attempt, wait: dict, m: dict, mr: dict) -> str:
        return MergeCoordinator.for_runner(self).merge_start(a, wait, m, mr)

    def _merge_job_finished(self, a: Attempt, wait: dict, mr: dict,
                            result: tuple[int, str] | None) -> str:
        return MergeCoordinator.for_runner(self).merge_job_finished(a, wait, mr, result)

    def _merge_order_hold(self, a: Attempt, m: dict) -> str | None:
        return MergeCoordinator.for_runner(self).merge_order_hold(a, m)

    def _merge_only_refusal(self, a: Attempt, wait: dict, m: dict, env: dict) -> str | None:
        return MergeCoordinator.for_runner(self).merge_only_refusal(a, wait, m, env)

    def _run_merge_command(self, argv: list[str], env: dict) -> tuple[int, str]:
        return MergeCoordinator.for_runner(self).run_merge_command(argv, env)

    def _wait_cycle(self, a: Attempt, wait: dict) -> str:
        return WakeDispatcher.for_runner(self).wait_cycle(a, wait)

    def _told_cycles(self, task_id: str) -> tuple[str | None, list]:
        return WakeDispatcher.for_runner(self).told_cycles(task_id)

    def _claim_cycle(self, a: Attempt, sig: str) -> bool | None:
        return WakeDispatcher.for_runner(self).claim_cycle(a, sig)

    def _waiting_on_me(self, a: Attempt, target8: str) -> tuple[Attempt, dict] | None:
        return WakeDispatcher.for_runner(self).waiting_on_me(a, target8)

    def resume_ready(self, room: int) -> int:
        return AttemptLifecycle.for_runner(self).resume_ready(room)

    def _recheck_checkpoint_quarantine(self, a: Attempt) -> None:
        WorkspaceCoordinator.for_runner(self).recheck_checkpoint_quarantine(a)

    def _branch_blocked(self, a: Attempt) -> bool:
        return WorkspaceCoordinator.for_runner(self).branch_blocked(a)

    def _hold_for_branch(self, a: Attempt, exc: BranchInUse) -> None:
        WorkspaceCoordinator.for_runner(self).hold_for_branch(a, exc)

    def _legacy_handoff_ready(self, a: Attempt, route: str) -> bool:
        return AttemptLifecycle.for_runner(self).legacy_handoff_ready(a, route)

    def _release_legacy_gate(self, a: Attempt) -> bool:
        # The old native writer is proven absent first. Keep an uncertain release
        # durable: a timeout must not erase the only pointer to its reservation.
        return AttemptLifecycle.for_runner(self).release_legacy_gate(a)

    def _resume_one(self, a: Attempt) -> None:
        AttemptLifecycle.for_runner(self).resume_one(a)

    def _resume_one_ordinary(self, a: Attempt, *, metadata=False) -> None:
        AttemptLifecycle.for_runner(self).resume_one_ordinary(a, metadata=metadata)

    def _restore_session_verdict(self, a: Attempt, paths: list[str], restored: list[dict]) -> tuple[bool, str]:
        return WorkspaceCoordinator.for_runner(self).restore_session_verdict(a, paths, restored)

    # {"session_id", "attempt", "moves": {stale path: current path}}: what the path guard of this native
    # session refuses. Keyed by session, not attempt: an ownership return resumes the same session.
    WORKSPACE_MOVES = "workspace_moves"
    # the same shape: the moves the next resumed turn of this attempt has not been told about yet
    MOVED_NOTICE = "workspace_moved_notice"

    def _moved_restore_guarded(self, a: Attempt, paths: list[str], meta: list[dict]) -> bool:
        return WorkspaceCoordinator.for_runner(self).moved_restore_guarded(a, paths, meta)

    def _path_guard_ready(self, a: Attempt) -> bool:
        return WorkspaceCoordinator.for_runner(self).path_guard_ready(a)

    def _restore_moves(self, a: Attempt, paths: list[str]) -> dict[str, str]:
        return WorkspaceCoordinator.for_runner(self).restore_moves(a, paths)

    def _session_moves(self, a: Attempt, key: str) -> dict[str, str] | None:
        return WorkspaceCoordinator.for_runner(self).session_moves(a, key)

    def _moved_marks(self, a: Attempt, paths: list[str]) -> tuple[dict[str, str], int]:
        return WorkspaceCoordinator.for_runner(self).moved_marks(a, paths)

    def _moved_notice(self, a: Attempt) -> str:
        return WorkspaceCoordinator.for_runner(self).moved_notice(a)

    def _path_guard_launch(self, a: Attempt) -> str | None:
        return WorkspaceCoordinator.for_runner(self).path_guard_launch(a)

    def _news_since_last_turn(self, a: Attempt) -> str:
        return AttemptLifecycle.for_runner(self).news_since_last_turn(a)

    def _evidence_edges(self, task_id: str, task8: str) -> str:
        return AttemptLifecycle.for_runner(self).evidence_edges(task_id, task8)

    def _new_comment_since(self, task_id: str, at: dt.datetime) -> bool:
        return AttemptLifecycle.for_runner(self).new_comment_since(task_id, at)

    def _correction_rearmed(self, task_id: str, failed_at: dt.datetime) -> bool:
        return AttemptLifecycle.for_runner(self).correction_rearmed(task_id, failed_at)

    def _failed_recently(self, task_id: str, failed_at: dt.datetime) -> bool:
        return AttemptLifecycle.for_runner(self).failed_recently(task_id, failed_at)

    def _issued_paths(self, attempt_id: str, paths: list[str]) -> list[str]:
        return WorkspaceCoordinator.for_runner(self).issued_paths(attempt_id, paths)

    def _pool_alias_notice(self, a: Attempt, issued: list[str], prefix: str) -> str:
        return WorkspaceCoordinator.for_runner(self).pool_alias_notice(a, issued, prefix)

    FRESH_START_REASONS = first_start.FRESH_START_REASONS

    def _first_prompt(self, task: dict, mode: str, paths: list[str], changed: dict | None = None,
                      attempt_id: str = "") -> str:
        return AttemptLifecycle.for_runner(self).first_prompt(task, mode, paths, changed, attempt_id)

    @staticmethod
    def _git_status(path: str, *, write_policy: LaneWritePolicy | None = None) -> list[str] | None:
        return WorkspaceCoordinator.git_status(path, write_policy=write_policy)

    def _own_hold_hours(self) -> float:
        return ReviewCoordinator.for_runner(self).own_hold_hours()

    def _verdict_re(self, own: bool = False) -> re.Pattern | None:
        return ReviewCoordinator.for_runner(self).verdict_re(own=own)

    def _has_verdict_candidate(self, comments: list[dict], since: dt.datetime, theirs, mine) -> bool:
        return ReviewCoordinator.for_runner(self).has_verdict_candidate(comments, since, theirs, mine)

    def _verdict_event(self, comments: list[dict], since: dt.datetime, heads, hit: list | None = None,
                       task: dict | None = None) -> str:
        return ReviewCoordinator.for_runner(self).verdict_event(comments, since, heads, hit, task=task)

    def _own_work(self, task_id: str, comments: list[dict]) -> tuple[Attempt, dt.datetime, dict | None] | None:
        return ReviewCoordinator.for_runner(self).own_work(task_id, comments)

    @staticmethod
    def _heads(targets: list[tuple[str, str]], gl: "GitLabReads | None") -> list[str] | None:
        return ReviewCoordinator.heads(targets, gl)

    def _task_heads(self, task_id: str) -> list[str] | None:
        return ReviewCoordinator.for_runner(self).task_heads(task_id)

    def _ship_since(self, task: dict, comments: list[dict], since: dt.datetime) -> bool:
        return MergeCoordinator.for_runner(self).ship_since(task, comments, since)

    def _stale_ci_baseline(self, a, wait: dict) -> str:
        return WakeDispatcher.for_runner(self).stale_ci_baseline(a, wait)

    def _jobs_wait_problem(self, a: Attempt, outcome: Outcome) -> str:
        return WakeDispatcher.for_runner(self).jobs_wait_problem(a, outcome)

    def _missing_pipeline_wait(self, a: Attempt, outcome: Outcome) -> str:
        return WakeDispatcher.for_runner(self).missing_pipeline_wait(a, outcome)

    def _canceled_pipeline_wait(self, a: Attempt, outcome: Outcome) -> tuple[str, bool]:
        return WakeDispatcher.for_runner(self).canceled_pipeline_wait(a, outcome)

    def _unattended_ci_wait(self, a: Attempt, outcome: Outcome) -> str:
        return WakeDispatcher.for_runner(self).unattended_ci_wait(a, outcome)

    def _dead_wait_text(self, a: Attempt, kind: str, target: str, ci, merged, parked: bool = False) -> str:
        return WakeDispatcher.for_runner(self).dead_wait_text(a, kind, target, ci, merged, parked=parked)

    def _red_success_text(self, target: str, row: dict, sha: str, pid: int, status: str) -> str:
        return WakeDispatcher.for_runner(self).red_success_text(target, row, sha, pid, status)

    def _red_head_delivered(self, a: Attempt, target: str, sha: str, pid: int, status: str,
                            generation: str) -> bool:
        return WakeDispatcher.for_runner(self).red_head_delivered(a, target, sha, pid, status, generation)

    def _blocked_merge_text(self, target: str, row: dict, cause: str, pid: int = 0, status: str = "") -> str:
        return WakeDispatcher.for_runner(self).blocked_merge_text(target, row, cause, pid=pid, status=status)

    def _delivered_manual_plain_wait(self, a: Attempt, target: str) -> str:
        return WakeDispatcher.for_runner(self).delivered_manual_plain_wait(a, target)

    def _manual_state_delivered(self, a: Attempt, target: str, sha: str, pid: int, generation: str) -> bool:
        return WakeDispatcher.for_runner(self).manual_state_delivered(a, target, sha, pid, generation)

    def _result_new_to_agent(self, a: Attempt, target: str, ci: dict, sha: str, pid: int, status: str) -> bool:
        return WakeDispatcher.for_runner(self).result_new_to_agent(a, target, ci, sha, pid, status)

    @staticmethod
    def _foreign_change_text(head: str, card: str, target: str = "") -> str:
        return WakeDispatcher.foreign_change_text(head, card, target)

    @staticmethod
    def _dead_change_text(kind: str, target: str, sha: str, pid: int, status: str) -> str:
        return WakeDispatcher.dead_change_text(kind, target, sha, pid, status)

    def _owns_mr(self, a: Attempt, row: dict, target: str) -> bool:
        return WakeDispatcher.for_runner(self).owns_mr(a, row, target)

    def _foreign_mr_card(self, a, row: dict | None, target: str) -> str | None:
        return WakeDispatcher.for_runner(self).foreign_mr_card(a, row, target)

    @staticmethod
    def _mr_text(row: dict) -> str:
        return WakeDispatcher.mr_text(row)

    def _mr_cards_elsewhere(self, a: Attempt, row: dict, target: str, first: bool = False) -> list[str]:
        return WakeDispatcher.for_runner(self).mr_cards_elsewhere(a, row, target, first=first)

    def _ship_on_head(self, a: Attempt, row: dict, target: str) -> bool:
        return MergeCoordinator.for_runner(self).ship_on_head(a, row, target)

    def _bind_ci_attempt(self, outcome: Outcome, at: str) -> Outcome:
        return WakeDispatcher.for_runner(self).bind_ci_attempt(outcome, at)

    def _forget_spent_ci_delivery(self, a: Attempt, outcome: Outcome) -> None:
        WakeDispatcher.for_runner(self).forget_spent_ci_delivery(a, outcome)

    def _card_wait_told(self, a: Attempt, outcome: Outcome) -> str:
        return WakeDispatcher.for_runner(self).card_wait_told(a, outcome)

    def _drop_sent_back_card_wait(self, a: Attempt, outcome: Outcome, why: str) -> None:
        WakeDispatcher.for_runner(self).drop_sent_back_card_wait(a, outcome, why)

    def _deployed_wait_told(self, a: Attempt, outcome: Outcome) -> str:
        return WakeDispatcher.for_runner(self).deployed_wait_told(a, outcome)

    def _asks_an_agent(self, w: dict) -> bool:
        return WakeDispatcher.for_runner(self).asks_an_agent(w)

    def _ci_delivered(self, task_id: str, key: str) -> str:
        return WakeDispatcher.for_runner(self).ci_delivered(task_id, key)

    def _own_declared_wait(self, task: dict) -> Outcome | None:
        return ReviewCoordinator.for_runner(self).own_declared_wait(task)

    def _review_event(self, task: dict, since: dt.datetime, declared: Outcome | None, comments: list[dict]) -> str:
        return ReviewCoordinator.for_runner(self).review_event(task, since, declared, comments)

    @staticmethod
    def _qa_infra_refusal(reason: str) -> bool:
        return ReviewCoordinator.qa_infra_refusal(reason)

    def _unstartable_hold(self, task: dict, comments: list[dict]) -> str:
        return ReviewCoordinator.for_runner(self).unstartable_hold(task, comments)

    @staticmethod
    def _review_state_sig(task: dict) -> str:
        return ReviewCoordinator.review_state_sig(task)

    def _review_hold(self, task: dict) -> str:
        return ReviewCoordinator.for_runner(self).review_hold(task)

    def _ship_merge_wait(self, task: dict, mode: str = "review") -> bool:
        return MergeCoordinator.for_runner(self).ship_merge_wait(task, mode=mode)

    def _ship_due_pass(self) -> None:
        MergeCoordinator.for_runner(self).ship_due_pass()

    def _ship_due_one(self, tid: str, task: dict | None = None) -> bool:
        return MergeCoordinator.for_runner(self).ship_due_one(tid, task=task)

    def _ship_handed_back(self, a: Attempt) -> None:
        MergeCoordinator.for_runner(self).ship_handed_back(a)

    def _review_without_verdict(self, attempt_id: str) -> bool:
        return ReviewCoordinator.for_runner(self).review_without_verdict(attempt_id)

    def _review_ending(self, attempt_id: str) -> str:
        return ReviewCoordinator.for_runner(self).review_ending(attempt_id)

    def _review_cap_hold(self, task: dict, comments: list[dict], cap: int) -> str:
        return ReviewCoordinator.for_runner(self).review_cap_hold(task, comments, cap)

    def _review_cap_hand_up(self, task: dict, starts: int, since: dt.datetime) -> str:
        return ReviewCoordinator.for_runner(self).review_cap_hand_up(task, starts, since)

    def _review_cap_request(self, task: dict, rec: dict, since: dt.datetime) -> None:
        ReviewCoordinator.for_runner(self).review_cap_request(task, rec, since)

    def _review_attempt_lines(self, tid: str, since: dt.datetime) -> list[str]:
        return ReviewCoordinator.for_runner(self).review_attempt_lines(tid, since)

    def _review_mr_heads(self, tid: str) -> str:
        return ReviewCoordinator.for_runner(self).review_mr_heads(tid)

    def _refeed_max(self) -> dt.timedelta:
        return ReviewCoordinator.for_runner(self).refeed_max()

    def _own_wait_pending(self, declared: Outcome | None, worked: dt.datetime) -> bool:
        return ReviewCoordinator.for_runner(self).own_wait_pending(declared, worked)

    def _review_gate_refused(self, task: dict, reason: str) -> None:
        ReviewCoordinator.for_runner(self).review_gate_refused(task, reason)

    @staticmethod
    def _hours_since(since: dt.datetime) -> int:
        return ReviewCoordinator.hours_since(since)

    def _unreviewed(self, task: dict, since: dt.datetime) -> None:
        ReviewCoordinator.for_runner(self).unreviewed(task, since)

    def _family_hold(self, task: dict) -> str:
        return GateCoordinator.for_runner(self).family_hold(task)

    def _with_override_marks(self, adapter, argv: list[str], task_id: str, harness: str) -> list[str]:
        return AttemptLifecycle.for_runner(self).with_override_marks(adapter, argv, task_id, harness)

    def _effort_choice(self, a: Attempt, comments: list[dict]) -> "effort_policy.Choice | None":
        return AttemptLifecycle.for_runner(self).effort_choice(a, comments)

    def _effort_trigger(self, a: Attempt, comments: list[dict]) -> str:
        return AttemptLifecycle.for_runner(self).effort_trigger(a, comments)

    def _card_verdict(self, comments: list[dict]) -> str:
        """The newest review verdict on the card ('SHIP', 'DO-NOT-SHIP' or ''), read as the review gate
        reads one: another author's verdict line, the lane's own only as a plain verdict line, never a
        request that lists both verdicts. No commit is required: a rejection of any head is current
        until a newer verdict outranks it."""
        return ReviewCoordinator.for_runner(self).card_verdict(comments)

    def _effort_record(self, a: Attempt, choice: "effort_policy.Choice", log_path: Path,
                       native_argv: list[str]) -> None:
        AttemptLifecycle.for_runner(self).effort_record(a, choice, log_path, native_argv)

    def _launch_read_only(self, a: Attempt | None) -> bool:
        return GateCoordinator.for_runner(self).launch_read_only(a)

    def _quota_admission_required(self, a: Attempt | None) -> bool:
        return GateCoordinator.for_runner(self).quota_admission_required(a)

    def _hook_env(self, task_id: str, mode: str, phase: str, attempt: Attempt | None = None,
                  gate: dict | None = None, attestation: dict[str, str] | None = None) -> dict:
        return GateCoordinator.for_runner(self).hook_env(task_id, mode, phase, attempt, gate, attestation)

    LAUNCH_OBS_TTL = 60.0

    def _probe_adapter(self, harness: str):
        return GateCoordinator.for_runner(self).probe_adapter(harness)

    def _capture_launch(self, task_id: str, attempt: Attempt | None) -> launch_probe.Observation | None:
        return GateCoordinator.for_runner(self).capture_launch(task_id, attempt)

    def _launch_hold_reason(self, obs: launch_probe.Observation) -> str:
        return GateCoordinator.for_runner(self).launch_hold_reason(obs)

    def _run_hook(self, argv: list[str], env: dict, timeout: int) -> tuple[int, str, str]:
        return GateCoordinator.for_runner(self).run_hook(argv, env, timeout)

    @staticmethod
    def _kv(text: str) -> dict:
        return GateCoordinator.kv(text)

    @staticmethod
    def _neurohub_reservation(a: Attempt, gate: dict) -> tuple | None:
        return GateCoordinator.neurohub_reservation(a, gate)

    def _gate(self, phase: str, task_id: str, mode: str, attempt: Attempt | None = None,
              gate: dict | None = None, *, require_capacity: bool = False) -> tuple[str, dict]:
        return GateCoordinator.for_runner(self).gate(phase, task_id, mode, attempt, gate, require_capacity=require_capacity)

    def _note_route_hold(self, reason: str, at: dt.datetime | None = None) -> bool:
        return GateCoordinator.for_runner(self).note_route_hold(reason, at)

    def _turn_end(self, task_id: str, mode: str, attempt: Attempt | None, gate: dict, outcome: str,
                  *, require_confirmation: bool = False, attestation: dict[str, str] | None = None) -> bool:
        return GateCoordinator.for_runner(self).turn_end(task_id, mode, attempt, gate, outcome, require_confirmation=require_confirmation, attestation=attestation)

    def _remember_gate(self, a: Attempt, gate: dict) -> None:
        GateCoordinator.for_runner(self).remember_gate(a, gate)

    def _gate_of(self, a: Attempt) -> dict:
        return GateCoordinator.for_runner(self).gate_of(a)

    def _log_hold(self, kind: str, task8: str, reason: str, episode: str = "") -> None:
        GateCoordinator.for_runner(self).log_hold(kind, task8, reason, episode)

    def _clear_hold_log(self, task8: str, *episodes: str) -> None:
        GateCoordinator.for_runner(self).clear_hold_log(task8, *episodes)

    def _release_gate(self, a: Attempt, outcome: str) -> None:
        GateCoordinator.for_runner(self).release_gate(a, outcome)

    def _pending_releases(self, task_id: str, agent: str | None = None) -> list[dict]:
        return GateCoordinator.for_runner(self).pending_releases(task_id, agent)

    def _save_pending(self, task_id: str, items: list[dict]) -> None:
        GateCoordinator.for_runner(self).save_pending(task_id, items)

    def _put_pending(self, task_id: str, entry: dict) -> None:
        GateCoordinator.for_runner(self).put_pending(task_id, entry)

    def _drop_pending(self, task_id: str, res: str) -> None:
        GateCoordinator.for_runner(self).drop_pending(task_id, res)

    def _pending_attestation(self, task_id: str, gate: dict | None) -> dict[str, str]:
        return GateCoordinator.for_runner(self).pending_attestation(task_id, gate)

    def _escalate_gate_release(self, task_id: str, pend: dict, tries: int, at: dt.datetime) -> None:
        GateCoordinator.for_runner(self).escalate_gate_release(task_id, pend, tries, at)

    def _mark_gate_release_escalated(self, task_id: str, pend: dict, tries: int, at: dt.datetime) -> dict:
        return GateCoordinator.for_runner(self).mark_gate_release_escalated(task_id, pend, tries, at)

    def retry_gate_releases(self) -> None:
        GateCoordinator.for_runner(self).retry_gate_releases()

    def release_stale_gates(self) -> None:
        GateCoordinator.for_runner(self).release_stale_gates()

    def _local_writer(self, task_id: str) -> str:
        return GateCoordinator.for_runner(self).local_writer(task_id)

    def _renew_gate(self, a: Attempt) -> None:
        GateCoordinator.for_runner(self).renew_gate(a)

    def _current_adapter_profile(self, harness: str) -> str:
        return GateCoordinator.for_runner(self).current_adapter_profile(harness)

    def _base_adapter_profile(self, harness: str) -> str:
        return GateCoordinator.for_runner(self).base_adapter_profile(harness)

    def _clear_pool_gate_hold(self, pool_ref: str, *, keep_streak: bool = False) -> None:
        GateCoordinator.for_runner(self).clear_pool_gate_hold(pool_ref, keep_streak=keep_streak)

    def _clear_pool_gate_hold_for_admit(self, task_id: str, gate: dict) -> None:
        GateCoordinator.for_runner(self).clear_pool_gate_hold_for_admit(task_id, gate)

    def _matching_pool_hold(self, task_id: str, gate: dict | None, *, env_checked: bool) -> dict | None:
        return GateCoordinator.for_runner(self).matching_pool_hold(task_id, gate, env_checked=env_checked)

    def _clear_agent_gate_hold(self) -> None:
        GateCoordinator.for_runner(self).clear_agent_gate_hold()

    def _lift_overflow_hold(self, task_id: str) -> None:
        GateCoordinator.for_runner(self).lift_overflow_hold(task_id)

    def invalidate_capacity_holds(self, why: str) -> bool:
        return GateCoordinator.for_runner(self).invalidate_capacity_holds(why)

    def _route_event(self) -> None:
        GateCoordinator.for_runner(self).route_event()

    def _gate_implementation(self) -> str | None:
        return GateCoordinator.for_runner(self).gate_implementation()

    def _gate_event(self, task: dict) -> None:
        GateCoordinator.for_runner(self).gate_event(task)

    def hold_reason(self, task: dict, mode: str, log_change: bool = True) -> str:
        return GateCoordinator.for_runner(self).hold_reason(task, mode, log_change)

    def _assignment_scope_reason(self, task: dict, mode: str, publish: bool = False) -> str:
        return GateCoordinator.for_runner(self).assignment_scope_reason(task, mode, publish)

    def _hold_reason(self, task: dict, mode: str, reconcile: bool = False) -> str:
        return GateCoordinator.for_runner(self)._hold_reason(task, mode, reconcile)

    def _awaits_reviewer(self, task: dict, mode: str) -> bool:
        return ReviewCoordinator.for_runner(self).awaits_reviewer(task, mode)

    def _prep_cleared(self, task: dict, edges: list[dict]) -> bool:
        return GateCoordinator.for_runner(self).prep_cleared(task, edges)

    def _blocked_verdict(self, blockers: list[dict]) -> str:
        return GateCoordinator.for_runner(self).blocked_verdict(blockers)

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

    def _source_review_candidates(self, held: set[str]) -> list[dict]:
        return ReviewCoordinator.for_runner(self).source_review_candidates(held)

    def _work_order(self, work: list[dict]) -> list[dict]:
        """Priority order, with decision requests addressed to this agent first (an answer frees
        the asking card) and tasks that wait for new input after a cap last (they hold no slot and
        must not stand in front of ready work)."""
        ordered = order(work)
        waiting = set(self.store.marked(self.agent.name, CAP_WAIT))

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
            mono = time.monotonic()
            ready = {a.task_id: a for a in self.store.by_state(self.agent.name, ("ready",))}
            busy = {a.task_id for a in self.store.by_state(self.agent.name, ACTIVE + ("waiting",))}
            for task_id, a in ready.items():
                weight = self._ramp_weight(task_id, resuming=True)
                if (weight <= 0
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
        waiting = set(self.store.marked(self.agent.name, CAP_WAIT))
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

    def start_new(self, room: int) -> int:
        return start_queue.start_new(self, room)

    def _break_review_streaks(self) -> None:
        """A hold of the whole runner (quota pause, memory, full worktree pool) means the start gate was
        not asked this tick: refusals on either side of it are not consecutive, so the streaks start over."""
        ReviewCoordinator.for_runner(self).break_review_streaks()

    def _pool_full(self) -> bool:
        return WorkspaceCoordinator.for_runner(self).pool_full()

    def _shared_gate_hold(self, default_ttl: float, task_id: str = "") -> tuple[float, dict | None]:
        return GateCoordinator.for_runner(self).shared_gate_hold(default_ttl, task_id)

    def _record_gate_hold(self, task: dict, reason: str, gate: dict) -> None:
        GateCoordinator.for_runner(self).record_gate_hold(task, reason, gate)

    def _hold_matching_pool(self, task: dict, mode: str, held: dict, gate: dict, log_kind: str = "start") -> None:
        GateCoordinator.for_runner(self).hold_matching_pool(task, mode, held, gate, log_kind)

    def _start_one(self, task: dict, *, overflow_retry: bool = False,
                   recovery_permission: dict | None = None) -> bool:
        return AttemptLifecycle.for_runner(self).start_one(task, overflow_retry=overflow_retry, recovery_permission=recovery_permission)

    def _start_one_permitted(self, task: dict, *, overflow_retry: bool = False,
                             recovery_permission: dict | None = None) -> bool:
        return AttemptLifecycle.for_runner(self).start_one_permitted(task, overflow_retry=overflow_retry, recovery_permission=recovery_permission)

    def _start_mark(self, name: str) -> None:
        AttemptLifecycle.for_runner(self).start_mark(name)

    def _log_slow_start(self, a: Attempt) -> None:
        AttemptLifecycle.for_runner(self).log_slow_start(a)

    def _overflow_refeed(self, task: dict, superseded: Attempt) -> bool:
        return AttemptLifecycle.for_runner(self).overflow_refeed(task, superseded)

    def _hold_adopted_start(self, a: Attempt) -> bool:
        # The attempt now owns the transferred journal. Keep it open for resume,
        # including any restored edits, while releasing the card and turn reservation.
        return AttemptLifecycle.for_runner(self).hold_adopted_start(a)

    def _start_attempt(self, task: dict, mode: str, a: Attempt, backoff: float,
                       *, recovery: dict | None = None, ops: dict | None = None) -> bool:
        return AttemptLifecycle.for_runner(self).start_attempt(task, mode, a, backoff, recovery=recovery, ops=ops)

    REPO_PREFLIGHT = "repo_preflight"

    def _repo_preflight_refused(self, a: Attempt, task: dict, backoff: float, resume: bool = False, *,
                                links: list[dict] | None = None, checked_out: bool = False) -> bool:
        return WorkspaceCoordinator.for_runner(self).repo_preflight_refused(a, task, backoff, resume, links=links, checked_out=checked_out)

    def _repo_access_contact(self) -> str:
        return WorkspaceCoordinator.for_runner(self).repo_access_contact()

    def _repo_preflight_key(self, verdict) -> str:
        return WorkspaceCoordinator.for_runner(self).repo_preflight_key(verdict)

    def _repo_preflight_note(self, task_id: str, verdict) -> None:
        WorkspaceCoordinator.for_runner(self).repo_preflight_note(task_id, verdict)

    REPO_HOLD_RECHECK_SECONDS = 600

    def _repo_preflight_hold(self, task: dict, mode: str) -> str:
        return WorkspaceCoordinator.for_runner(self).repo_preflight_hold(task, mode)

    def _remember_children(self, task: dict) -> None:
        try:
            kids = [k for k in self.mesh.subtasks(task["id"]) if self.cats.category(k) in OPEN_CHILD]
            self.store.mark(self.agent.name, task["id"], "children",
                            ",".join(sorted(f"{k['id'][:8]}:{k.get('status_id')}" for k in kids)))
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
        WorkspaceCoordinator.for_runner(self).recheck_slots()

    def _dead_slot_reason(self, slot: dict) -> str:
        return WorkspaceCoordinator.for_runner(self).dead_slot_reason(slot)

    def free_dead_slots(self) -> list[str]:
        return WorkspaceCoordinator.for_runner(self).free_dead_slots()

    def _ownership_retire_reason(self, task_id: str, note: dict) -> str:
        return WorkspaceCoordinator.for_runner(self).ownership_retire_reason(task_id, note)

    def retire_ownership_snapshots(self) -> list[str]:
        return WorkspaceCoordinator.for_runner(self).retire_ownership_snapshots()

    # ------------------------------------------------------------------ tick
    def refresh_me(self) -> None:
        try:
            fresh = self.mesh.me()
            self.me = fresh.get("agent", fresh)
            self.effects.agent_id = self.agent_id
        except MeshError:
            if not self.me:
                raise
            return                               # outage: the last valid repository access stands
        # first action of every tick, before resume_ready/start_new: a changed grant applies now
        if self.access.observe(self.me):
            self._apply_access()

    @property
    def lane_repos(self) -> list:
        """RepoSpecs this lane may lease now. Legacy (no explicit Mesh state yet): the config's
        agents.repos, live. Mesh: host-inventory entries whose canonical project Mesh allows."""
        return self.access.lane_repos(self.agent.repos, self.cfg.host_repositories)

    def _attempt_repos(self, a: Attempt) -> list:
        return WorkspaceCoordinator.for_runner(self).attempt_repos(a)

    def _apply_access(self) -> None:
        WorkspaceCoordinator.for_runner(self).apply_access()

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
            env = session_env(env)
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
            outcome = self.chat.check(env_of)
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
        since = iso(dt.datetime.fromtimestamp(held, dt.timezone.utc))
        minutes = int((self.chat.clock() - held) // 60)
        why = ("routed to a harness without a chat command" if self.chat.hold_kind == "route"
               else "a restart waits for an idle moment that does not come")
        text = (f"[mesh-runner] Lane {self.agent.name}: standing chat session {self.chat.spec.session} has been "
                f"held for {minutes} min ({why}). Held since {since}; the chat may be unanswered.")
        return operator_alert.signal(self.store, "chat_hold:" + self.agent.name, since, text, self.emit,
                                     now=at, repeat_hours=math.inf, incident="chat_hold",
                                     lane=self.agent.name, reason=why)

    def tick(self) -> dict:
        with workspace_execution_policy(getattr(self, "_lane_write_policy", None)):
            return self._tick()

    def _tick(self) -> dict:
        self._check_lane_admission()
        # progress.step names each phase: a lane bound by the runner republishes its row from
        # inside a long phase, and a slow tick is logged with the phases that took its time
        self._settle_armed = False                 # the mid-tick passes wait for this tick's settle step
        progress.step("refresh")
        self.refresh_me()
        progress.ready()          # the cap is known: a lane without a row of its own publishes one now
        source_review.manifest_review.advertise(self)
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
        repo_admission.consume(self.cfg.state_dir, self.agent.name, self._repo_admission_request)
        local_canon.consume(self)
        maintenance.consume(self.cfg.state_dir, self.agent.name, self._maintenance_request)
        self._step("mentions")
        mention_replay.consume(self)
        self.deliver_mentions()
        room = self.cap() - self.store.active_count(self.agent.name)
        self._claim_ramp(room)
        self._step("resume")
        room = self.resume_ready(room)
        self._step("start")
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
        self._between(step=True)
        progress.step(name)

    def publish_skips(self) -> None:
        """Show on each task the agent does not run why it waits (feeder parity):
        the hold reason, or its place in the queue when only capacity holds it."""
        if not self.cfg.mesh_effects or time.monotonic() < self._skips_due:
            return
        self._skips_due = time.monotonic() + SKIP_EVERY.total_seconds()
        try:
            tasks = [t for t in self.candidates() if t.get("_mode") != source_review.MODE]
        except MeshError as e:
            log.warning("%s: skip states: %s", self.agent.name, e)
            return
        self._queue_seen = (len(tasks), iso())     # board services read how much work waits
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
            if self._awaits_reviewer(t, mode):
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
        eligible = sum(r["decision"] == "eligible" for r in rows)
        return {"agent": self.agent.name, "agent_id": self.agent_id, "cap": self.cap(), "active": active,
                "auth_holds": auth.status(self.store),
                "disk_hold": self.pool.disk_hold(),
                "memory_hold": self.memgate.describe() if self.memgate.check() else "",
                "load_hold": self.loadgate.describe() if self.loadgate.check() else "",
                "would_start": min(eligible, max(0, self.cap() - active)), "tasks": rows}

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
        cutoff = iso(now() - dt.timedelta(days=OWN_PROFILE_DAYS))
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
        pause_details = op_pause.details(self.cfg.state_dir, self.agent.name)
        out = {"agent": self.agent.name, "cap": self.cap(), "paused": self.paused(),
               "launch_mode": self.launch_mode,
               "pause_tokens": [d["token"] for d in pause_details],
               "pause_token_details": pause_details,
               "repository_access": {**self.access.describe(),
                                     "lane_repos": sorted(r.name for r in self.lane_repos)},
               "auth_holds": auth.status(self.store, profiles=self._own_profiles()),
               "harness_holds": harness_hold.status(self.store),
               "start_holds": start_hold.status(self.store),
               "attempts": [{"task": a.task8, "task_id": a.task_id, "state": a.state, "title": a.title[:60],
                             "session": a.session_id, "wait": a.wait.get("kind", ""), "harness": a.harness,
                             "turns": a.turns, "since": a.updated_at,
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
        if self._start_error and time.monotonic() < self._starts_paused_until:
            out["error"] = f"starts paused: {self._start_error}"   # alerting reads this field
        refusals = self._restore_refusal_rows()
        if refusals:
            out["restore_refusals"] = refusals         # alerting reads count, target and error
        refused = self._suspend_refusal_rows()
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


STALL_TICKS = 10
MIN_SLEEP_SECONDS = 5.0                # a slow Mesh must not turn polling into one request a second
WAKE_DEBOUNCE_SECONDS = 5.0            # events inside this window after a tick start collapse into one wake tick
STALL_MIN_SECONDS = 900.0              # a first fetch of a big repo may legitimately take minutes
PULSE_SECONDS = 30.0                   # a lane inside a long tick republishes its row at most this often
FIRST_STATUS_SECONDS = 30.0            # a new process's first status.json waits at most this long for the lanes' rows
SLOW_START_SECONDS = 60.0              # a start (reserve gate to spawn) longer than this is logged with its steps
SLOW_TICK_SECONDS = 120.0              # a tick longer than this is logged with the phases that took its time
STOP_GRACE_SECONDS = 60.0


def _lane_row(row: dict) -> bool:
    """A row the lane computed from its own state (cap, pause, attempts): not the placeholder of a lane
    that has published nothing yet, nor the bare error of a tick that raised."""
    return "attempts" in row


class TaskOwners:
    """Task id -> agent name, shared by every agent loop and the event endpoint thread; one lock guards it."""

    def __init__(self) -> None:
        self._owner: dict[str, str] = {}
        self._lock = threading.Lock()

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
        # Refuse the full old configuration before constructing any lane or
        # invoking its account environment helper. A removed lane's historical
        # rows and fence can remain in this registry without disabling others.
        for agent in cfg.agents:
            lane_admission.preflight(self.store, cfg, agent)
        github = GitHub(cfg.github_token, cfg.github_api_url, cfg.github_orgs) if (cfg.github_orgs or cfg.github_token) else None
        gitlab = GitLab(cfg.gitlab_url, cfg.gitlab_token, github) if (cfg.gitlab_url or github) else None
        # one sqlite connection per agent: each agent ticks in its own thread (run_forever)
        self.agents = [AgentRunner(cfg, a, Store(cfg.state_dir / "runner.sqlite"), gitlab=gitlab,
                                   limit_router=routers.get(a.name))
                       for a in cfg.agents]
        if self.agents:                    # one host, one memory and one load gate for every agent thread
            for ar in self.agents[1:]:
                ar.memgate = self.agents[0].memgate
                ar.loadgate = self.agents[0].loadgate
                ar.ramp = self.agents[0].ramp          # its gates are the shared ones above
        self._latest: dict[str, tuple[dict, float]] = {}
        self._tick_done: dict[str, float] = {}       # per agent: when its last tick returned
        self._tick_failed: dict[str, str] = {}       # per agent: the error of its last tick, if it raised
        self._ignored_next = 0.0
        self.ignored_freed_bytes = 0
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
        if assignee:
            names |= {ar.agent.name for ar in self.agents if ar.agent_id == assignee}
            if task_id and names:
                self._task_owner.set(task_id, next(iter(names)))
        owner = self._task_owner.get(task_id) if task_id else ""
        if owner:
            names.add(owner)
        if author:                                       # author_id is a Mesh agent id: map it to the loop's name
            author_names = {ar.agent.name for ar in self.agents if ar.agent_id == author}
            names -= author_names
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

    def tick(self) -> list[dict]:
        config_reload.poll_runner(self)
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
        """status.json for operators; optional Prometheus textfile for alerting."""
        stamp = time.time()
        runner_status.publish(self, out, stamp)
        if not self.cfg.metrics_file:
            return
        oldest = min((float(r.get("tick_at", stamp)) for r in out), default=stamp)   # the slowest agent's last tick
        lines = ["# TYPE mesh_runner_last_tick_seconds gauge", f"mesh_runner_last_tick_seconds {oldest:.0f}",
                 "# TYPE mesh_runner_pool_ignored_freed_bytes_estimate_total counter",
                 f"mesh_runner_pool_ignored_freed_bytes_estimate_total {getattr(self, 'ignored_freed_bytes', 0)}",
                 "# TYPE mesh_runner_checkpoint_gc_freed_bytes_estimate_total counter",
                 f"mesh_runner_checkpoint_gc_freed_bytes_estimate_total {getattr(self, 'checkpoint_gc_freed_bytes', 0)}",
                 "# TYPE mesh_runner_attempts gauge", "# TYPE mesh_runner_agent_error gauge",
                 "# TYPE mesh_runner_agent_paused gauge", "# TYPE mesh_runner_agent_pause_tokens gauge",
                 "# TYPE mesh_runner_agent_pause_tokens_expired gauge",
                 "# TYPE mesh_runner_chat_hold_seconds gauge"]
        if getattr(self, "checkpoint_bytes", None) is not None:
            lines += ["# TYPE mesh_runner_checkpoint_bytes gauge", f"mesh_runner_checkpoint_bytes {self.checkpoint_bytes}"]
        for st in out:
            name = st.get("agent", "?")
            lines.append(f'mesh_runner_agent_error{{agent="{name}"}} {1 if "error" in st else 0}')
            lines.append(f'mesh_runner_agent_paused{{agent="{name}"}} {1 if st.get("paused") else 0}')
            lines.append(f'mesh_runner_agent_pause_tokens{{agent="{name}"}} {len(st.get("pause_tokens", []))}')
            expired = sum(1 for d in st.get("pause_token_details", []) if isinstance(d, dict) and d.get("expired"))
            lines.append(f'mesh_runner_agent_pause_tokens_expired{{agent="{name}"}} {expired}')
            if "chat_hold_since" in st:        # how long the agent's standing chat has not been (re)started
                held = st["chat_hold_since"]
                lines.append(f'mesh_runner_chat_hold_seconds{{agent="{name}"}} {max(0, int(stamp - held)) if held else 0}')
            counts: dict[str, int] = {}
            for a in st.get("attempts", []):
                counts[a["state"]] = counts.get(a["state"], 0) + 1
            for state in ("running", "starting", "waiting", "ready", "unknown"):
                lines.append(f'mesh_runner_attempts{{agent="{name}",state="{state}"}} {counts.get(state, 0)}')
        try:                                    # chats and cards share interactive_max_sessions
            boundary = getattr(self.cfg, 'lane_write_boundary', None)
            tmux = (interactive.Tmux(self.cfg.tmux_binary, socket_path=boundary.tmux_socket)
                    if boundary else interactive.Tmux(self.cfg.tmux_binary))
            listed = tmux.all_windows()
            chats = sum(1 for _, w in listed if w.startswith(interactive.CHAT_PREFIX))
            lines += ["# TYPE mesh_runner_interactive_windows gauge",
                      f'mesh_runner_interactive_windows{{kind="card"}} {len(listed) - chats}',
                      f'mesh_runner_interactive_windows{{kind="chat"}} {chats}',
                      "# TYPE mesh_runner_interactive_max_sessions gauge",
                      f"mesh_runner_interactive_max_sessions {self.cfg.interactive_max_sessions}"]
        except Exception as e:
            log.warning("interactive window gauge: %s", type(e).__name__)
        try:
            tmp = Path(str(self.cfg.metrics_file) + ".tmp")
            tmp.write_text("\n".join(lines) + "\n")
            os.chmod(tmp, 0o644)
            tmp.replace(self.cfg.metrics_file)
        except OSError as e:
            log.warning("metrics file: %s", e)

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
        for ar in self.agents if cfg.ignored_cleanup else ():
            if time.monotonic() >= deadline:
                break
            try:
                res = pool_ops.prune_ignored(pool_of(ar), idle_hours=cfg.ignored_cleanup_idle_hours, apply=True,
                                             deadline=deadline)
                self.ignored_freed_bytes = getattr(self, "ignored_freed_bytes", 0) + res["freed_bytes"]
            except Exception as e:
                log.warning("%s: ignored cleanup failed: %s", ar.agent.name, e)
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
        with self._latest_lock:   # no row of its own yet (first tick, or the last one raised): publish early
            eager = not _lane_row(self._latest.get(ar.agent.name, ({}, 0.0))[0])
        progress.bind((lambda: self._pulse(ar, status, started_wall)) if callable(status) else None,
                      PULSE_SECONDS, eager=eager)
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
        say which tick and phase); ``tick_done_at`` is when the last tick returned. An agent with
        neither a finished tick nor a beat for STALL_TICKS polls (and at least STALL_MIN_SECONDS)
        is reported as an error, so a wedged thread shows in status and metrics instead of a
        frozen healthy row; a long tick that keeps making progress is not wedged."""
        now_unix = time.time() if now_unix is None else now_unix
        limit = max(STALL_MIN_SECONDS, STALL_TICKS * self.cfg.poll_seconds)
        out = []
        with self._latest_lock:
            latest = dict(self._latest)
            done = dict(self._tick_done)
        for ar in self.agents:
            row, at = latest.get(ar.agent.name, ({"agent": ar.agent.name}, self._started))
            row = dict(row, tick_at=round(at))
            if ar.agent.name in done:
                row["tick_done_at"] = round(done[ar.agent.name])
            if now_unix - at > limit:
                row["error"] = f"no tick finished for {int(now_unix - at)}s"
            out.append(row)
        return out

    def _await_first_rows(self, stop: threading.Event, budget: float = FIRST_STATUS_SECONDS) -> None:
        """Hold this process's first status.json until every lane has published a row of its own (or the
        error of its tick), at most ``budget`` seconds. Written at once, the file carries a placeholder for
        every lane still reading its Mesh identity: no cap, pause state or attempts, which every reader
        takes for an unknown state until the next write. Meanwhile the previous process's last file
        stands, younger than any reader's limit; a lane still silent at the deadline keeps its placeholder."""
        deadline = time.monotonic() + budget
        while not stop.is_set():
            with self._latest_lock:
                rows = {ar.agent.name: self._latest.get(ar.agent.name, ({}, 0.0))[0] for ar in self.agents}
            missing = [name for name, row in rows.items() if not (_lane_row(row) or "error" in row)]
            left = deadline - time.monotonic()
            if not missing:
                return
            if left <= 0:
                log.warning("first status without a row of its own for %d lane(s): %s", len(missing),
                            ", ".join(missing[:5]))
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

    def _start_chat(self, stop: threading.Event) -> None:
        services.start_chat(self, stop)

    def _start_meta_receiver(self, stop: threading.Event) -> None:
        services.start_meta_receiver(self, stop)

    def _native_config_receiver(self, policy):
        return services.native_config_receiver(self, policy)

    def _start_extension(self, stop: threading.Event):
        return services.start_extension(self, stop)

    def run_forever(self, stop: threading.Event | None = None) -> None:
        stop = stop or threading.Event()
        self._started = time.time()
        threads = [threading.Thread(target=self._agent_loop, args=(ar, stop), name=f"agent-{ar.agent.name}",
                                    daemon=True) for ar in self.agents]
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
        self._start_chat(stop)
        self.answer_desk = answer_desk.build(self.cfg, self.agents)    # None unless cardless_question_lanes
        if self.answer_desk is not None:
            self.answer_desk.start(stop)
        self._start_meta_receiver(stop)
        service = self._start_extension(stop)
        from .service_process import Supervisor
        self.supervisor = Supervisor(self.cfg)       # services listed in service_processes; none = nothing runs
        self.supervisor.start()
        try:
            self._await_first_rows(stop)
            while not stop.is_set():
                config_reload.poll_runner(self)
                self._prune_ignored_if_due()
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
