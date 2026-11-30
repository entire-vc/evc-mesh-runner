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
from types import SimpleNamespace
from pathlib import Path

from . import answer_desk
from . import effort_policy
from . import profile_runtime
from . import api_mode
from . import pricing
from . import turn_usage
from . import checkout_fence
from . import chat_diag
from . import op_pause
from . import progress
from . import spend
from . import operator_alert
from . import harness_hold
from . import start_hold
from . import op_resolve
from . import asks
from . import card_wait_reconcile
from . import limit_hold
from . import deploy_inventory
from . import next_action
from . import merge_order
from . import reviewer_merge
from . import source_review
from . import review_cap
from . import inputs
from . import prompt as prompts
from . import repo_admission
from . import repo_requirements
from . import repo_access
from . import git_index_admission
from . import maintenance
from . import delivery_requests
from . import headless_acceptance
from . import workspace_requests
from . import workspace_readiness
from . import auth
from . import launch_readiness
from . import launch_probe
from . import interactive
from . import path_guard
from . import delivery_recovery
from . import launch_guard
from . import watchdog
from .adapters.base import Adapter, Launch, LaunchExecError, LaunchProbeDenied, TurnResult, group_alive, interrupt_group, pid_reused, proc_stamp, read_events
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
from . import receipt_wait
from . import gmail_watch
from . import lifecycle
from . import lifecycle_wait
from . import services
from . import recovery_wait
from . import stall_wait
from . import config_receipt
from . import config as config_mod
from .config import AgentConfig, RunnerConfig, read_env_file
from .effects import (ACCESS_LABELS, BACKLOG_BLOCKER, EDGE_REMOVED_MARK, DECISION_REQUEST_LABEL, SKIP_EVALUATE, SKIP_EVERY, Effects, own_schedule,
                      own_schedule_of, skip_state, is_ops_request)
from .chat import ChatConfigError, ChatKeeper, ChatSpec, env_digest
from .hostmem import LoadGate, LoadThresholds, MemoryGate, StartRamp, Thresholds
from .mesh import Checkout, MeshClient, MeshError, automation_comment
from .outcome import QUOTA_TIME_WAIT_GUIDANCE, quota_time_wait, open_mr_time_wait_guidance, QUEUE_WAIT_GUIDANCE, MANUAL_WAIT_GUIDANCE, DECISION_WAIT_GUIDANCE, Outcome, from_typed, typed_unparsed, foreign_code_wait, mr_merged_wait
from . import gate_owner
from . import card_wait
from .selection import (AMBIGUOUS, CLOSED, StatusCategories, _read_unique_elsewhere, blocking_edges, blocking_tasks,
                        known_category, order, parse_time, start_after_hold, static_skip_reason)
from .store import ACTIVE, OPEN, Attempt, Store, iso, now
from . import observation_budget
from .wake import (_read_pinned, ci_result_detail, GitHub, GitLab, ProviderUnavailable, red_merge_statuses, wait_generation, changed_since, check as wake_check, foreign_comment, foreign_comments, is_human_comment, wakes_on_comment,
                   own_card_comment_event,
                   GITLAB_MR_URL, gitlab_mr_targets, vcs_event, typed_event, typed_wait, ci_delivery_key, ci_observation,
                   ci_observation_gen, ci_attempt_baseline, manual_pipeline_text, pipeline_host, owner_action_delivered, Delivered, PIPELINE_DONE,
                   blocked_mr_next_step, foreign_mr_next_step, mr_merge_blocker, is_foreign, split_provider, target_jobs_state, UnknownJobs)
from .workspace import DIRTY_HOLD_NOTE, base_lock as maintenance_lock, RepoSpec, BranchInUse, InventoryError, MaintenanceHeld, RestoreRefused, WorkspaceError, WorkspacePool, CheckpointSuspendError, git
from .workspace_scope import (RECEIPT_KEY, assignment_problem, metadata_instructions, metadata_only, metadata_receipt,
                              read_only, recorded_scope)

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
GAVE_UP_REFED_NOTE = "gave up: started again in a fresh session"   # note of the attempt that gave up and was re-fed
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
# attempts that did no work of their own: the task left the agent while it was parked
LEFT_WHILE_IDLE = ("task left the agent while waiting", "task left the agent before resuming")
OWN_REVIEW_RESENT = "sent to review again: the card stays in review, the review router assigns the reviewer"
CLOCK_SLACK = dt.timedelta(minutes=2)     # runner clock vs Mesh clock when matching comments to an attempt
SELF_ECHO = dt.timedelta(minutes=2)       # webhooks of the agent's own last push/merge land this late
GITLAB_DOWN_SECONDS = 120                 # after a failed GitLab read, review checks skip GitLab this long
# A persisted time WAIT is checked for an open merge request of its card at most this often (a Mesh
# links read and a forge read per check); a new time WAIT is checked once, when it is settled.
OPEN_MR_RECHECK_SECONDS = 600
GITHUB_PR_URL = re.compile(r"^https?://github\.com/([^/]+/[^/]+?)/pull/(\d+)")
ENUMERATED_VERDICTS = re.compile(r"\b(?:SHIP|DO-NOT-SHIP)\b\s*(?:/|\||,|\bor\b)\s*\b(?:SHIP|DO-NOT-SHIP)\b")


def verdict_line(body: str, m: re.Match) -> tuple[str, str]:
    """(the whole line that carries the verdict of ``m``, that line from the start of the match on).

    A verdict pattern led by ``^\\W*`` in multiline mode starts its match on a blank line above the
    verdict: ``\\W`` takes the newline. A hand-off comment has exactly that shape ("Handed over to X.",
    a blank line, "Verify: SHIP @sha"), and a line taken from the start of the match came out empty: no
    sha, so no runner merge wait on 20 of 49 SHIP verdicts (17.11), and the enumerated-verdict check read
    the blank line instead of the verdict. The line is found from the verdict word itself."""
    groups = m.re.groupindex
    at = m.start("verdict") if "verdict" in groups and m.start("verdict") >= 0 else -1
    if at < 0:
        lead = m.group(0)
        at = m.start() + len(lead) - len(lead.lstrip())
    first = body.rfind("\n", 0, at) + 1
    whole = body[first:].split("\n", 1)[0]
    return whole, body[max(first, m.start()):].split("\n", 1)[0]
CARD_ID8 = re.compile(r"(?<![0-9a-f])[0-9a-f]{8}(?![0-9a-f])", re.I)   # a card short id named in MR text
MR_CARD_PROBES = 6                        # other cards read to find the one an MR is linked to
OPEN_CHILD = {"todo", "in_progress", "review", "backlog"}
ENV_PASSTHROUGH = ("PATH", "HOME", "USER", "LOGNAME", "SHELL", "LANG", "TMPDIR", "TERM", "TZ", "SSH_AUTH_SOCK")
QUOTA_HINT = re.compile(
    r"rate.?limit|usage limit|quota|too many requests"
    r"|\b(?:HTTP(?:/\d(?:\.\d)?)?(?:\s+Error)?|API Error|status(?:\s+code)?)\s*[:=]?\s*429\b", re.I)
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
AUTH_HARNESSES = ("claude", "codex", "agy", *neurohub.PROVIDERS)
AGY_AUTH_UNSENT = "agy-auth-unsent"
NEUROHUB_AUTH_UNSENT = "neurohub-auth-unsent"
NEUROHUB_BACKOFF_UNSENT = "neurohub-backoff-unsent"
NEUROHUB_SESSION_MISSING = "neurohub-session-missing-unsent"
NEUROHUB_DELIVERY_UNKNOWN = "headless-native-delivery-unknown"
EGRESS_HINT = re.compile(r"\begress_unavailable\b")
POLICY_REFUSAL_HINT = re.compile(r"flagged for possible cybersecurity risk", re.I)
# Codex says "No saved session found with ID …" when it cannot resume a thread
NO_SESSION_HINT = re.compile(r"no conversation found|no saved session found|session .*not found|thread .*not found", re.I)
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


def unknown_comment(resolution: str, diagnostic: str, process_gone: bool, taken: bool = False) -> str:
    """The card's comment when a turn's prompt delivery cannot be proven: what happened, what it means for the
    card, what happens next. Readable without the code; the technical reason stays on the last line. ``taken``:
    the driver's journal shows the session took this prompt, so "did not confirm" would be false."""
    if resolution == NEUROHUB_DELIVERY_UNKNOWN:
        return ("[runner] The request may have reached NeuroHub. The card is held for delivery evidence "
                "or operator resolution.\nTechnical: MANDATORY DELIVERY PENDING: " + resolution + diagnostic)
    after = (f"If nothing new appears, the runner ends this attempt by itself in {UNKNOWN_QUIET_MINUTES} min and "
             "the card starts again in a fresh session." if process_gone else
             f"Its process still runs; once it ends with nothing new, the attempt ends by itself after "
             f"{UNKNOWN_QUIET_MINUTES} min and the card starts again in a fresh session.")
    if resolution == delivery_recovery.TAKEN_THEN_FAILED:
        what = ("[runner] The session took the last prompt and worked on it, then failed before its result was "
                "recorded, so this turn's result is unknown. The prompt is not sent again (the session had it), ")
    elif taken:
        what = ("[runner] The session took the last prompt, but the end of the turn could not be read from the "
                "session's own record, so this turn's result is unknown. The prompt is not sent again (the session "
                "had it), ")
    else:
        what = ("[runner] The session did not confirm that it received the last prompt, so this turn's result is "
                "unknown. The prompt is not sent again (it may have reached the session), ")
    return (what + "and the card is held meanwhile; nothing is needed from the card's owner. " + after + "\n"
            "Technical: MANDATORY DELIVERY PENDING: " + resolution + diagnostic + "; operator signalled.")


def quiet_comment(minutes: int) -> str:
    return ("[runner] The held turn is closed: its session process is gone and nothing new arrived for "
            f"{minutes} min, so whether it received the prompt cannot be settled any more. The prompt was not "
            "sent again; the card starts in a fresh session, which reads the card and continues from its state.")


def unsent_scope_comment(minutes: int) -> str:
    return ("[runner] The held turn is closed: its last prompt was never sent, and the lane's workspaces or "
            f"harness changed while it waited, so it was not sent into the new scope. Nothing changed for {minutes} "
            "min; the card starts in a fresh session, which reads the card and continues from its state.")


def same_workspaces(pinned, current) -> bool:
    """The workspaces an unsent prompt was written for are the attempt's: the same leased paths in any order.
    On 2026-11-16/17 a lane's repositories came back in another order under three waiting attempts, and the
    order alone sent each to ``unknown``."""
    return isinstance(pinned, list) and sorted(map(str, pinned)) == sorted(map(str, current or []))


def own_cut_comment(cut: str) -> str:
    return (f"[runner] The turn was stopped by the Runner ({cut}). The session had taken the prompt, so it is not "
            "sent again; the card starts in a fresh session, which reads the card and continues from its state.")


def public_harness_error(text: str) -> str:
    """A bounded diagnostic for Mesh/prompts; arbitrary provider text stays local.

    Harness errors can quote requests, credentials or URLs. Pattern redaction
    cannot identify an unlabelled secret, so publish only fixed categories and a
    fingerprint which the operator can match against the local turn log.
    """
    if POLICY_REFUSAL_HINT.search(text):
        category = "content policy refusal"
    elif QUOTA_HINT.search(text):
        category = "provider limit or overload"
    elif NO_SESSION_HINT.search(text):
        category = "session not found"
    elif re.search(r"prompt is too long|context (?:window|length)|maximum context", text, re.I):
        category = "context limit"
    elif "Not inside a trusted directory" in text:
        category = "Not inside a trusted directory"
    else:
        category = "harness error"
    fingerprint = hashlib.sha256(text.encode()).hexdigest()[:12]
    return f"{category} [sha256:{fingerprint}; details in local turn log]"


SECRET_SHAPES = re.compile(r"(?i)(bearer\s+\S+|\b(?:sk|ghp|glpat|xox[abp])[-_][\w-]{8,}|://[^/\s:@]+:[^/\s@]+@"
                           r"|\b\w*(?:token|passw(?:or)?d|secret|key|auth|credential)\w*\s*[=:]\s*\S+|\b[A-Za-z0-9+/_-]{32,}\b)")


def startup_error_excerpt(text: str, limit: int = 300) -> str:
    """The first ``limit`` characters of a harness error when no session ever began (bad flag,
    prompt not pasted, window gone). Token-shaped strings are masked; the full text stays local. The
    excerpt is published inside an inline code span: a backtick becomes an apostrophe, so CLI text
    cannot close the span and its Markdown (links, emphasis) stays literal."""
    flat = " ".join(text.split()).replace("`", "'")
    return SECRET_SHAPES.sub("[redacted]", flat)[:limit]


class LockLost(Exception):
    """A fenced write of the Runner was refused while it settled the turn: the settlement stops here and
    nothing more is written under the refused lock. The attempt has ended failed (``checkout lost``), or,
    when the lock went with the card (review, the turn's own command), it is settled again next tick."""


class TaskEnvHeld(chat_diag.EnvDenied):
    def __init__(self, note: str = ""):
        super().__init__(note or f"{NEUROHUB_ENV_HOLD}: the card is no longer admitted", "env_command_failed")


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
GATE_HOLD = 75                      # start gate exit code: hold starts of this agent (EX_TEMPFAIL)
GATE_HOLD_TASK = 76                 # start gate exit code: hold this task only; try the agent's next
TASK_ENV_HOLD = "TASK_ENV_HOLD=neurohub_pilot_not_admitted"
NEUROHUB_ENV_HOLD = "NeuroHub pilot route held"
NEUROHUB_ROUTE_CHANGED = f"{NEUROHUB_ENV_HOLD}: the admitted route changed"
GATE_HOLD_SECONDS = 120
OWN_PROFILE_DAYS = 3       # a lane's status lists auth holds of the logins it launched this recently
# An ``unknown`` attempt whose turn process group is gone and whose native evidence stayed unchanged this long is
# ended by the runner the way an operator token ends it: nothing new can prove the delivery any more.
UNKNOWN_QUIET_MINUTES = 15
PAUSE_DENIAL = ": op_pause"      # note suffix of a launch refused because a pause landed mid-tick
HOLD_RELOG_SECONDS = 1800
# a lane the runtime route holds with one unchanged reason this long is an incident nobody sees in
# the log: one operator alert
ROUTE_HOLD_ALERT_SECONDS = 1800
_EVENTS_LOCK = threading.Lock()
MODEL_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._\-\[\]]{0,63}")   # a name, never a flag
EFFORTS = ("low", "medium", "high", "xhigh", "max")
TASK_HOLD_SECONDS = 600                # a hold of one task (gate exit 76): re-asked when the task changes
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
# A card handed back while the reviewer's turn still holds its writer slot is looked at again this often between
# the steps of the author's tick, for at most SHIP_DUE_TTL_SECONDS; after that the ordinary start path has it.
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
    if agent.harness == "codex":
        return CodexAdapter(agent.binary or "codex", agent.args, agent.codex_profile)
    if agent.harness == "kimi":
        return KimiAdapter(agent.binary or "kimi", agent.args)
    if agent.harness == "zcode":
        return ZCodeAdapter(agent.binary or "zcode", agent.args)
    if agent.harness == "agy":
        return AgyAdapter(agent.binary or "agy", agent.args, admission_commands=agent.admission_commands,
                          mcp_allow=agent.mcp_allow)
    if agent.harness in neurohub.PROVIDERS:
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
    if harness in neurohub.PROVIDERS:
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



ADDRESS = re.compile(r"^\s*(?:↻\s*NEXT\s*:?\s*|ROUTE\s*:?\s*|❓\s*(?:\*\*)?Blocking\s+)?((?:@[\w\-]+(?:\.[\w\-]+)*[\s,]*)+)",
                     re.I | re.M)
HANDLE = re.compile(r"@([\w\-]+(?:\.[\w\-]+)*)")


def addressed(text: str, slug: str) -> bool:
    """True when a line of ``text`` opens by addressing ``@slug`` (an ask), not when the
    name only appears inside a sentence (a `⏳ WAIT decision:@slug` line does not open
    with an address: the waiter files that request itself)."""
    slug = slug.casefold()
    return any(h.casefold() == slug for run in ADDRESS.findall(text) for h in HANDLE.findall(run))


def mention_request(body: str, slug: str) -> bool:
    """An address alone is a notification. Look for a question or request in its addressed block."""
    blocks = []
    active = False
    for line in body.splitlines():
        if ADDRESS.match(line):
            active = addressed(line, slug)
        if active:
            blocks.append(line)
    text = "\n".join(blocks)
    if not text:
        return False
    # Quoted history is context, never a fresh request to the addressee.
    text = "\n".join(line for line in text.splitlines() if not line.lstrip().startswith(">"))
    text = re.sub(r"^\s*(?:@[\w.-]+[,:]?\s*)+", "", text)
    if re.match(r"^(?:merge|deploy|install|restart|review|check)\s+(?:is\s+)?(?:complete|completed|done|finished)\b", text, re.I):
        return False
    return bool("?" in text or re.search(
        r"\b(?:please|could you|can you|need you|пожалуйста|прошу|нужно|нужен|нужна|"
        r"подтверди\w*|проверь\w*|ответь\w*|посмотри\w*|сделай\w*|дай|выдай\w*|"
        r"разреши\w*|установи\w*|перезапусти\w*|выполни\w*|обнови\w*|выложи\w*|"
        r"смёржи\w*|смержи\w*|прими\w*|оставь\w*|закрой\w*|закрыть|влей\w*|выведи\w*|сними\w*|"
        r"верни\w*|исправь\w*|почини\w*|check|confirm|answer|review|deploy|install|restart|grant|merge)\b",
        text, re.I))


MERGE_TAIL_LINES = 40
MERGE_TAIL_CHARS = 6000
MERGE_LINE_CHARS = 2000        # bytes kept of one output line
MERGE_HISTORY = 8
MERGE_ENV_RETRIES = 3
MERGE_FOLLOWS = 5                  # head moves followed by the gate per wait
# the merge gate's last line when it is queued behind a pipeline: the one convention the runner parses
MERGE_QUEUED = re.compile(r"^\s*⏳\s*WAIT\s+pipeline:(?P<target>[\w.\-/]+#[1-9]\d{0,11})(?!\d)")
# the gate's last line when every check passed but the lane's GitLab identity may not merge into the
# target (a protected branch, a Developer author): the merge goes to the card's lead
MERGE_RIGHTS = re.compile(r"^\s*⛔\s*MERGE\s+RIGHTS\s+(?P<target>[\w.\-/]+![1-9]\d{0,11})(?!\d)")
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


def merge_404(tail: str, iid: str) -> bool:
    """The gate's output says GitLab answered 404 for merge request ``iid`` (glab: ``failed to get
    merge request <iid>: 404 Not Found``; the API path ``merge_requests/<iid>``), anywhere in the tail:
    tool noise may follow the refusal line."""
    pat = re.compile(r"(?i)(?:merge[ _]requests?[/ ]+!?" + re.escape(str(iid)) + r"(?!\d))[^\n]*\b404\b")
    return bool(pat.search(tail or ""))


def _drain_tail(stream, tail: "collections.deque[bytes]") -> None:
    """Read ``stream`` to EOF keeping only the last ``tail.maxlen`` non-blank lines, each cut to
    MERGE_LINE_CHARS bytes. Memory is bounded by lines x cap plus one read chunk, however much
    the child prints or however long one line is."""
    cur = bytearray()
    while True:
        chunk = stream.read(65536)
        if not chunk:
            break
        parts = chunk.split(b"\n")
        for n, part in enumerate(parts):
            if len(cur) < MERGE_LINE_CHARS:
                cur += part[:MERGE_LINE_CHARS - len(cur)]
            if n < len(parts) - 1:
                if cur.strip():
                    tail.append(bytes(cur))
                cur.clear()
    if cur.strip():
        tail.append(bytes(cur))


def _clip(tail) -> str:
    """The drained lines as text, the whole bounded by MERGE_TAIL_CHARS."""
    return "\n".join(ln.decode("utf-8", "replace") for ln in tail)[-MERGE_TAIL_CHARS:]


class _GitLabDown(Exception):
    pass


class _TargetUnreadable(Exception):
    pass


GITLAB_TARGET_UNREADABLE_SECONDS = 600


class _GitLabReads:
    """GitLab reads for one review evaluation: each MR or pipeline is read once. A
    network error or a 5xx means GitLab is down: it is skipped for a while (a timeout
    per target per tick otherwise). A 4xx is about that one target (outside the
    token's scope, deleted): only it is skipped, the others are read."""

    def __init__(self, runner: "AgentRunner"):
        self.runner, self.memo = runner, {}

    def _read(self, kind: str, target: str) -> dict:
        key = (kind, target)
        if key not in self.memo:
            mono = time.monotonic()
            if mono < self.runner._gitlab_down_until:
                raise _GitLabDown()
            if mono < self.runner._gitlab_unreadable.get(key, 0):
                raise _TargetUnreadable()
            try:
                self.memo[key] = (self.runner.gitlab.get_mr(target) if kind == "mr"
                                  else self.runner.gitlab.get_pipeline(target))
            except ProviderUnavailable as e:  # an explicit provider that is not configured: this target only
                self.runner._gitlab_unreadable[key] = mono + GITLAB_TARGET_UNREADABLE_SECONDS
                log.info("%s: %s %s: %s; skipped for %ss", self.runner.agent.name, kind, target, e,
                         GITLAB_TARGET_UNREADABLE_SECONDS)
                raise _TargetUnreadable() from None
            except urllib.error.HTTPError as e:
                if 400 <= e.code < 500:
                    self.runner._gitlab_unreadable[key] = mono + GITLAB_TARGET_UNREADABLE_SECONDS
                    log.info("%s: GitLab %s %s: HTTP %s; skipped for %ss", self.runner.agent.name, kind, target,
                             e.code, GITLAB_TARGET_UNREADABLE_SECONDS)
                    raise _TargetUnreadable() from None
                self._down(target, f"HTTP {e.code}")
            except (OSError, ValueError) as e:     # network, timeout, a body that is not JSON
                self._down(target, type(e).__name__)
        return self.memo[key]

    def _down(self, target: str, why: str) -> None:
        self.runner._gitlab_down_until = time.monotonic() + GITLAB_DOWN_SECONDS
        log.info("%s: GitLab read %s failed (%s); GitLab skipped for %ss", self.runner.agent.name, target, why,
                 GITLAB_DOWN_SECONDS)
        raise _GitLabDown() from None

    def get_mr(self, target: str) -> dict:
        return self._read("mr", target)

    def get_pipeline(self, target: str) -> dict:
        return self._read("pipeline", target)


GATE_PUBLIC_REASONS = {
    "human": "waits for a human decision",
    "profile": "runtime profile unavailable",
    "capacity": "runtime capacity unavailable",
    "review": "review admission unavailable",
    "writer": "card writer still active",
    "unknown": "held by the start gate",
}


# Older operators print the server's admit refusal as plain text without a typed code:
# "runtime.capacity: server admit hold acquire_refused:pool_exhausted". Only these exact
# capacity refusals are normalised; every other free-text reason keeps its own class.
LEGACY_CAPACITY_REFUSAL = re.compile(
    r"(?:capacity: )?(?:runtime\.capacity: )?server admit hold acquire_refused:pool_(?:exhausted|full)\b")
# The server admits one writer per card: the previous lane still holds the card's reservation.
# Not a capacity shortage and not a hold of the whole lane: only this card waits for the holder.
# The holder note comes from the operator client already sanitized and is re-validated here.
TASK_WRITER_REFUSAL = re.compile(
    r"(?:capacity: )?(?:runtime\.capacity: )?server admit hold acquire_refused:task_writer_active\b"
    r"(?: \[holder=(?P<holder>[A-Za-z0-9][A-Za-z0-9_.-]{0,39})(?: state=(?P<state>[a-z_]{1,16}))?[^\]]*\])?")


def writer_hold(reason: str) -> bool:
    return reason.startswith(GATE_PUBLIC_REASONS["writer"])


def _requires_release_confirmation(gate: dict) -> bool:
    """True only for an admitted reservation (``RES_ID`` + ``RES_ADMITTED == '1'``).
    A non-admitted intent was never consumed on the server, so its end hook runs once
    best-effort and must not enter or loop in ``gate_release_pending``."""
    return (isinstance(gate, dict) and bool(gate.get("RES_ID"))
            and str(gate.get("RES_ADMITTED") or "") == "1")


# The start gate's admit says the server's slot table refused this card's profile and that it
# recorded an overflow: the card's next reserve takes the next profile of its chain. That next
# reserve is due now, not after the hold and the rest of the tick (a long tick held such a card
# for over five minutes while the next profile had free slots). One more feed per call, never a loop.
OVERFLOW_KEY = "TASK_ROUTE_OVERFLOW"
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


def _writer_reason(m: re.Match) -> str:
    who = [f"holder={m['holder']}"] if m["holder"] else []
    if m["state"]:
        who.append(f"state={m['state']}")
    return GATE_PUBLIC_REASONS["writer"] + (f" ({', '.join(who)})" if who else "")


# Holds that a changed pool state or runtime route can make stale. Human, auth and
# ownership holds are never in this set.
CAPACITY_CLASS_REASONS = frozenset({GATE_PUBLIC_REASONS["capacity"], GATE_PUBLIC_REASONS["profile"]})


def gate_hold_reason(text: str) -> str:
    """Public diagnostic only: never copy values from hook KEY=VALUE output.

    Operators may emit HOLD_REASON_CODE; unknown codes fail closed. Legacy
    fleet reasons containing '=' are classified by their fixed prefix only.
    """
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    codes = [line.split("=", 1)[1].strip() for line in lines
             if line.startswith("HOLD_REASON_CODE=")]
    if codes:
        return (GATE_PUBLIC_REASONS.get(codes[0], GATE_PUBLIC_REASONS["unknown"])
                if len(codes) == 1 else GATE_PUBLIC_REASONS["unknown"])
    for line in lines:
        if re.match(r"[A-Z][A-Z0-9_]{0,40}=", line):
            continue
        writer = TASK_WRITER_REFUSAL.match(line)
        if writer:
            return _writer_reason(writer)
        if "=" not in line:
            if LEGACY_CAPACITY_REFUSAL.match(line):
                return GATE_PUBLIC_REASONS["capacity"]     # same class as the typed refusal
            return line[:200]  # existing operator text contract
        if line.startswith("waits for a human"):
            return GATE_PUBLIC_REASONS["human"]
        if (line.startswith("capacity:")
                or line.startswith("route: reserve_refused:pool_full:")
                or line.startswith("route: reserve_refused:capacity_unknown")):
            return GATE_PUBLIC_REASONS["capacity"]
        qa = re.match(r"(?:route: )?(qa_refused|qa_no_selection|qa_fail_closed|qa_artifact_unresolved):", line)
        if qa:
            # Preserve the finite QA tag used by review_gate_hold_pattern, never
            # profile IDs, trace payloads or arbitrary reason suffixes.
            sibling = re.match(r"(?:route: )?(qa_no_selection:(?:sibling_evidence_unknown|no_available_route))"
                               r"(?:\s|$)", line)
            if sibling:
                return sibling[1]
            return qa[1] + ": review admission unavailable"
        if re.match(r"route: (?:binding_denied|unavailable)(?:\s|$)", line):
            return GATE_PUBLIC_REASONS["profile"]
    return GATE_PUBLIC_REASONS["unknown"]


def _turn_number(path: Path) -> int:
    """Turn number of a standard log or a preserved retry log."""
    m = re.search(r"\.turn(\d+)(?:-retry[0-9a-f]{32})?\.", path.name)
    return int(m.group(1)) if m else 0


class AgentRunner:
    def __init__(self, cfg: RunnerConfig, agent: AgentConfig, store: Store, mesh: MeshClient | None = None,
                 adapter: Adapter | None = None, gitlab: GitLab | None = None):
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
        self._tmux = interactive.Tmux(cfg.tmux_binary)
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
        self._gate_failures: dict[tuple[str, str], int] = {}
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
                                   agent.name, agent.profile_dir, cfg.state_dir)
        self.pool = WorkspacePool(store, cfg.pool_root, agent.repos, agent.identity, env=self.env,
                                  owner=agent.name, min_free_gb=cfg.min_free_gb,
                                  checkpoint_exclude_names=cfg.checkpoint_exclude_names,
                                  archive_root=cfg.archive_root,
                                  archive_require_mount=cfg.archive_require_mount)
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
        self._ship_declared: set[str] = set()    # cards a pass declared during this start phase (stale feed rows)
        self._last_beat: dict[str, float] = {}
        self._closed_seen: set[str] = set()      # attempts whose closed card the beat saw once
        self._last_wake_check: dict[str, float] = {}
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
        return interactive.wrap(base, self.agent.name, self.launch_mode, self.cfg.state_dir,
                                self.cfg.tmux_binary, self.cfg.interactive_max_sessions,
                                background_wait_minutes=self.cfg.background_wait_minutes,
                                memory_floor=(self.cfg.memory_hold_free_pct, self.cfg.memory_hold_swap_mb))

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

    def _fresh_env(self, task_id: str = "", reason: str = "") -> dict[str, str]:
        route = self._task_route(task_id) if task_id else ""
        if task_id and not route:
            self._start_route_back(task_id)     # before the read: account routing reads the lane's record
        env = self._read_env(task_id, route, reason=reason or ("start" if task_id else "lane"))
        return self._apply_env(env, route)

    def _start_route_back(self, task_id: str) -> None:
        """A lane its routing moved off a held harness (``start_hold``: ``moved``) comes back to it once the
        hold no longer covers the lane's configuration of it: lifted by a probe elsewhere, cleared, dropped
        out as stale, reopened as another generation, or the lane's model/flags changed. A moved lane
        launches nothing there, so it also takes its turn at the hold's probe: one launch per probe interval
        for the whole host. Account routing reads ``returned`` and puts the lane back on its primary."""
        for harness, (raw, record) in start_hold.routes(self.store, self.agent.name).items():
            if record.get("state") != start_hold.MOVED:
                continue
            hold = start_hold.active(self.store, harness)
            fp = self._start_fingerprint(harness, str(record.get("task") or task_id))
            cause = ("lifted" if not hold or hold.get("since") != record.get("since")
                     or fp not in (hold.get("fps") or {}) else "")
            if not cause and start_hold.probe(self.store, harness, hold):
                cause = "probe"
            if not cause:
                continue
            value = {**record, "state": start_hold.RETURNED, "cause": cause, "at": iso()}
            value.pop("probe", None)
            if cause == "probe":
                value["probe"] = True
            if start_hold.set_route(self.store, self.agent.name, harness, raw, value):
                self.emit("start_route", None, harness=harness, state=start_hold.RETURNED, cause=cause,
                          since=str(record.get("since") or ""))
                log.warning("%s: the %s start hold %s: the lane's route returns to %s", self.agent.name, harness,
                            "lets this lane probe" if cause == "probe" else "no longer covers this lane",
                            harness)

    def _start_route_off(self, a: Attempt, harness: str, held: dict) -> bool:
        """A held launch on the lane's route asks the lane's routing to move it off ``harness``, as a provider
        limit does, once per lane and hold generation: ``MESH_RUNNER_LIMIT_SOURCE=start_hold``
        with the harness and the hold's ``since``, which account routing checks against this store before it
        follows the lane's quota_edges. True when the route moved (exit 0): the next read of the lane's env
        routes elsewhere and the card's unsent prompt goes there. Any other exit keeps the hold, with no
        provider-limit streak and no limit hold. A card on its own route (label, provider refusal) never moves
        the lane."""
        if getattr(self, "_card_routed", False) or not self.agent.on_limit_command:
            return False
        since, lane = str(held.get("since") or ""), self.agent.name
        raw, record = start_hold.route(self.store, lane, harness)
        if not since or not start_hold.may_move(record, since):
            return False
        if not start_hold.set_route(self.store, lane, harness, raw,
                                    {"since": since, "state": start_hold.CALLING, "task": a.task_id, "at": iso()}):
            return False                        # another launch of the lane took this generation's call
        env = {k: v for k, v in os.environ.items()
               if k not in ("MESH_RUNNER_MODE", "MESH_RUNNER_LIMIT_WINDOW", "MESH_RUNNER_LIMIT_RESETS_AT",
                            "MESH_RUNNER_AUTH_PROFILE")}
        env.update(MESH_RUNNER_AGENT=lane, MESH_RUNNER_TASK=a.task_id, MESH_RUNNER_LIMIT_SOURCE="start_hold",
                   MESH_RUNNER_START_HOLD_HARNESS=harness, MESH_RUNNER_START_HOLD_SINCE=since)
        try:
            res = progress.run(self.agent.on_limit_command, text=True, timeout=120, env=env)
            rc, said = res.returncode, (res.stdout or "").strip()[:200]
        except (OSError, subprocess.TimeoutExpired) as exc:
            rc, said = None, type(exc).__name__
        state = start_hold.MOVED if rc == 0 else start_hold.REFUSED
        raw, _ = start_hold.route(self.store, lane, harness)
        start_hold.set_route(self.store, lane, harness, raw,
                             {"since": since, "state": state, "task": a.task_id, "rc": rc, "at": iso()})
        self.store.event(a.id, "start_route", json.dumps({"harness": harness, "since": since, "rc": rc}))
        self.emit("start_route", a, harness=harness, state=state, rc=rc, since=since, detail=said)
        log.warning("%s: #%s %s start hold since %s: the lane's routing %s (rc=%s) %s", lane, a.task8, harness,
                    since, "moved the lane" if rc == 0 else "kept the lane", rc, said)
        return rc == 0

    def _refusal_route(self, task_id: str) -> str:
        """The harness this card was moved to after a provider refused its content on another one
        (``_provider_refused``); '' when none, or when that harness is no longer configured here."""
        got = self.store.mark(self.agent.name, task_id, PROVIDER_REFUSAL_ROUTE)
        harness = got[0] if got and got[0] else ""
        return harness if harness and (harness == self.agent.harness or harness in self.alt_adapters) else ""

    def _task_route(self, task_id: str) -> str:
        """The harness one card runs on apart from the lane: after a provider refusal (``_refusal_route``,
        first), or the alt harness the card selects with the label ``runner-harness:<h>``. For the label,
        only a harness the agent lists in ``task_route_harnesses`` AND configures under ``alt`` is honoured;
        the lane's global route (env command, pins) is untouched for every other card. Unknown/unlisted -> ''."""
        refused = self._refusal_route(task_id)
        if refused:
            return refused
        allowed = set(self.agent.task_route_harnesses) & set(self.alt_adapters)
        if not allowed:
            return ""
        try:
            task = self._task(task_id)
        except MeshError:
            return ""
        for label in (task or {}).get("labels") or []:
            name = str(label.get("name") if isinstance(label, dict) else label)
            if name.startswith(TASK_ROUTE_PREFIX):
                h = name[len(TASK_ROUTE_PREFIX):].strip()
                if h in allowed:
                    return h
                log.warning("%s: #%s label %s ignored: harness not permitted for per-card routing",
                            self.agent.name, task_id[:8], name[:40])
        return ""

    def _read_env(self, task_id: str = "", task_harness: str = "",
                  chat_harnesses: list[str] | None = None, reason: str = "") -> dict[str, str]:
        """Read the session environment: env file, then the operator's env
        command (e.g. the account the lane is routed to now), then inline values.
        A failure stops the start: a session on the wrong identity is worse than none.
        For a card start/resume the command sees MESH_RUNNER_TASK / MESH_RUNNER_LANE, so an
        operator route may pin one card to its own account (per-card overflow); a chat or card-less
        read gets neither. Only the standing chat's read passes ``chat_harnesses``: the command sees
        MESH_RUNNER_STANDING_CHAT_HARNESSES and may route the chat to one of them."""
        env: dict[str, str] = {}
        if self.agent.env_file:
            try:
                env.update(read_env_file(self.agent.env_file))
            except (OSError, ValueError) as e:
                raise chat_diag.EnvDenied(f"env file unreadable: {type(e).__name__}", "env_file_unreadable") from None
        if self.agent.env_command:
            # the card identity is set here or not at all: a value the runner itself inherited
            # never reaches a chat or card-less read
            cmd_env = {k: v for k, v in os.environ.items() if k not in ("MESH_RUNNER_TASK", "MESH_RUNNER_LANE")}
            cmd_env.pop(TASK_HARNESS_VAR, None)
            cmd_env.pop(STANDING_CHAT_VAR, None)
            cmd_env.pop(ENV_REASON_VAR, None)
            if reason:
                cmd_env[ENV_REASON_VAR] = reason
            if chat_harnesses:
                cmd_env[STANDING_CHAT_VAR] = ",".join(chat_harnesses)
            if task_id:
                cmd_env.update(MESH_RUNNER_TASK=task_id, MESH_RUNNER_LANE=self.agent.name)
                if task_harness:
                    # the card runs on its own harness (_task_route): the env command builds that harness's env
                    cmd_env[TASK_HARNESS_VAR] = task_harness
            res = subprocess.run(self.agent.env_command, capture_output=True, text=True, timeout=60,
                                 env=cmd_env)
            if task_id and res.returncode == GATE_HOLD_TASK and res.stdout.strip() == TASK_ENV_HOLD:
                raise TaskEnvHeld()
            if res.returncode != 0:
                raise chat_diag.EnvDenied(f"env command failed (rc {res.returncode}): {res.stderr.strip()[:200]}", "env_command_failed")
            for line in res.stdout.splitlines():
                line = line.strip()
                if line and not line.startswith("#") and "=" in line:
                    k, v = line.removeprefix("export ").split("=", 1)
                    env[k.strip()] = v.strip().strip("'\"")
        env.update(self.agent.inline_env)
        env.pop(STANDING_CHAT_VAR, None)        # a request to the command, never session env
        env.pop(ENV_REASON_VAR, None)
        return env

    def _route_env(self, env: dict[str, str]) -> tuple[dict[str, str], str, object]:
        """``(session env, harness, profile)`` a read env routes the lane to. Pure: nothing shared is
        written (a chat takes its routing from here; ``_apply_env`` is what a card turn applies)."""
        env = dict(env)
        # the API route marker is a decision of the turn (api_mode), never session env
        env.pop(api_mode.PROFILE_VAR, None)
        env.pop(neurohub.ACCOUNT_VAR, None)
        env.pop(neurohub.PILOT_VAR, None)
        env.pop(neurohub.ROUTE_GENERATION_VAR, None)
        # the env command may route the lane to another harness profile (a Codex
        # profile on another account); it is an argument, not session env
        profile = env.pop(PROFILE_VAR, "")
        routed = env.pop(HARNESS_VAR, "") or self.agent.harness
        harness = routed if (routed == self.agent.harness or routed in self.alt_adapters) else self.agent.harness
        target = self.adapter_for(harness)
        if not hasattr(target, "profile"):
            return env, harness, None
        return env, harness, profile or getattr(target, "_base_profile", target.profile)   # not sticky

    def _apply_env(self, env: dict[str, str], task_route: str = "") -> dict[str, str]:
        """Take a read env for the lane: the harness and profile it routes to are set on the shared adapter
        (quick; the slow part is ``_read_env``)."""
        self._api_routed = str(env.get(api_mode.PROFILE_VAR, "") or "")
        neurohub_vars = (neurohub.ACCOUNT_VAR, neurohub.PILOT_VAR, neurohub.ROUTE_GENERATION_VAR)
        neurohub_env = {k: env[k] for k in neurohub_vars if k in env}
        env, harness, profile = self._route_env(env)
        if task_route:
            # per-card route: the permitted alt harness with its configured base profile, never the env's
            harness = task_route
            target = self.adapter_for(harness)
            profile = getattr(target, "_base_profile", getattr(target, "profile", None))
        if neurohub.account_ref(harness, neurohub_env):
            env.update(neurohub_env)
        self._routed_harness = harness
        self._card_routed = bool(task_route)     # the card's own harness (label, refusal), not the lane's
        target = self.adapter_for(harness)
        if hasattr(target, "profile"):
            if not hasattr(target, "_base_profile"):
                target._base_profile = target.profile
            target.profile = profile
        self.agent.env = env
        self.env = agent_env(self.agent)
        self.pool.env = self.env
        return self.env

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
        """Path metadata and ACLs can wake a hold; unrelated file activity cannot."""
        current = Path(path).absolute()
        paths = list((*reversed(current.parents), current))
        try:
            resolved = current.resolve(strict=False)
            paths.extend(part for part in (*reversed(resolved.parents), resolved) if part not in paths)
        except (OSError, RuntimeError):
            pass
        rows = []
        for part in paths:
            try:
                st = part.lstat()
                row = [str(part), st.st_dev, st.st_ino, st.st_uid, st.st_gid, st.st_mode]
                if sys.platform == "darwin":
                    acl = subprocess.run(["/bin/ls", "-lde", str(part)], capture_output=True,
                                         text=True, timeout=5)
                    # Ignore ls's timestamp/size header; only ACL entries are repair evidence.
                    row.append([line.strip() for line in acl.stdout.splitlines()
                                if re.match(r"^\s*\d+: ", line)])
                elif hasattr(os, "getxattr"):
                    try:
                        row.append(os.getxattr(part, "system.posix_acl_access").hex())
                    except OSError:
                        row.append("")
                rows.append(row)
            except OSError as exc:
                rows.append([str(part), exc.errno])
            except subprocess.SubprocessError as exc:
                rows.append([str(part), type(exc).__name__])
        return rows

    def _permission_blocked(self, a: Attempt, what: str) -> bool:
        key = "permission_hold:" + what
        mark = self.store.mark(a.agent, a.task_id, key)
        if not mark or not mark[0]:
            return False
        try:
            held = json.loads(mark[0])
            if (not isinstance(held, dict) or not isinstance(held.get("path"), str)
                    or not held["path"] or "\x00" in held["path"]
                    or not isinstance(held.get("signature"), list)):
                raise ValueError("invalid permission hold")
        except (TypeError, ValueError):
            # Legacy/corrupt metadata must not break the per-attempt error boundary.
            self.store.mark(a.agent, a.task_id, key, "")
            return False
        if held.get("attempt") != a.id:
            return False
        if self._permission_signature(held["path"]) == held["signature"]:
            return True
        # A changed path permits one normal retry, not a claim that recovery succeeded.
        self.store.mark(a.agent, a.task_id, key, "")
        self.store.event(a.id, "permission_path_changed", what)
        return False

    def _guard(self, a: Attempt, what: str, fn) -> None:
        """Error boundary per attempt and step. Repeated failures quarantine the
        step for a growing while (15m, 30m, 1h ... 4h) instead of failing every
        tick (and starving the others); a success clears only its own step."""
        key = (a.id, what)
        if what in PERMISSION_HOLD_STEPS and self._permission_blocked(a, what):
            return
        if time.monotonic() < self._quarantine.get(key, 0):
            return
        try:
            fn(a)
            self._errors.pop(key, None)
            self._strikes.pop(key, None)
            self._checkpoint_quarantine.pop(key, None)
        except LockLost as e:
            # the attempt already ended failed for its lost lock; not a failure of this step
            log.info("%s: %s #%s stopped: %s", self.agent.name, what, a.task8, e)
            self._errors.pop(key, None)
        except Exception as e:
            if (what in PERMISSION_HOLD_STEPS
                    and isinstance(e, PermissionError) and e.filename):
                path = str(Path(e.filename).absolute())
                held = {"attempt": a.id, "path": path, "signature": self._permission_signature(path)}
                try:
                    self.store.mark(a.agent, a.task_id, "permission_hold:" + what, json.dumps(held))
                    self.store.update(a, note=f"workspace permission held ({what}): {path}"[:500])
                    self.store.event(a.id, "workspace_permission_hold", f"{what}: {path}"[:500])
                except sqlite3.Error as err:      # not held: counted below as an ordinary failure
                    log.warning("%s: %s #%s permission hold not recorded: %s", self.agent.name, what, a.task8, err)
                else:
                    log.warning("%s: %s #%s permission held; repair exact path %s",
                                self.agent.name, what, a.task8, path)
                    return
            n = self._errors.get(key, 0) + 1
            self._errors[key] = n
            log.warning("%s: %s #%s failed (%d): %s", self.agent.name, what, a.task8, n, e)
            self._step_event(a, f"error:{what}", str(e)[:500])
            if n >= 3:
                strikes = self._strikes.get(key, 0)
                self._strikes[key] = strikes + 1
                self._errors.pop(key, None)
                hold = min(900 * 2 ** strikes, 14400)
                self._quarantine[key] = time.monotonic() + hold
                self._checkpoint_quarantine.pop(key, None)
                if isinstance(e, CheckpointSuspendError) and e.binding.get("generation"):
                    self._checkpoint_quarantine[key] = {**e.binding, "deadline": self._quarantine[key],
                                                        "resume_hold": self._resume_hold.get(a.id),
                                                        "cause": str(e)[:300]}
                self._step_event(a, f"quarantine:{what}", f"{hold}s after repeated failure: {str(e)[:300]}")
                try:
                    self._notice_retained_lease(a, what, e)
                except sqlite3.Error as err:
                    log.warning("%s: %s #%s retained-lease notice skipped: %s", self.agent.name, what, a.task8, err)

    def _restore_refused(self, a: Attempt, e: Exception) -> None:
        """Count one refused restore of this card's working copies. A store mark, so a runner
        restart does not reset the streak; status.json carries it (``restore_refusals``) and the
        fleet alerts on it, where a quiet retry with a growing pause used to hide it for hours."""
        try:
            held = self.store.mark(self.agent.name, a.task_id, RESTORE_REFUSALS)
            try:
                prev = json.loads(held[0]) if held and held[0] else {}
            except ValueError:
                prev = {}
            at = iso()
            streak = {"count": int(prev.get("count", 0)) + 1, "first": prev.get("first") or at, "last": at,
                      "target": getattr(e, "target", "") or prev.get("target", ""), "error": str(e)[:300]}
            self.store.mark(self.agent.name, a.task_id, RESTORE_REFUSALS, json.dumps(streak))
        except sqlite3.Error as err:
            log.warning("%s: #%s restore refusal not counted: %s", self.agent.name, a.task8, err)
            return
        log.warning("%s: #%s restore refused %d time(s) in a row (%s): %s", self.agent.name, a.task8,
                    streak["count"], streak["target"] or "target unknown", e)

    def _restore_succeeded(self, a: Attempt) -> None:
        """This card got its working copies (restored, or a fresh start): its refusal streak ends."""
        try:
            held = self.store.mark(self.agent.name, a.task_id, RESTORE_REFUSALS)
            if held and held[0]:
                self.store.mark(self.agent.name, a.task_id, RESTORE_REFUSALS, "")
        except sqlite3.Error as err:
            log.warning("%s: #%s restore refusal streak not cleared: %s", self.agent.name, a.task8, err)

    def _restore_refusal_rows(self) -> list[dict]:
        """The cards whose restore was refused lately, for status.json (the alert reads ``count``)."""
        cutoff = now() - dt.timedelta(seconds=RESTORE_REFUSALS_REPORT_SECONDS)
        try:
            marked = self.store.marked(self.agent.name, RESTORE_REFUSALS)
        except sqlite3.Error:
            return []
        rows = []
        for task_id, value in sorted(marked.items()):
            try:
                streak = json.loads(value)
                if dt.datetime.fromisoformat(streak["last"]) < cutoff:
                    continue
                rows.append({"task": task_id[:8], "task_id": task_id, "count": int(streak["count"]),
                             "since": str(streak.get("first", "")), "last": str(streak["last"]),
                             "target": str(streak.get("target", "")), "error": str(streak.get("error", ""))})
            except (ValueError, KeyError, TypeError):
                continue
        return rows

    def _suspend_workspaces(self, a: Attempt, site: str) -> None:
        """Snapshot this attempt's working copies and return its leases (``WorkspacePool.suspend``).
        A refusal keeps the leases and is counted in the card's durable streak (``suspend_refusals``);
        the exception goes on to the caller's step boundary unchanged. ``site`` names the caller:
        ownership (settle of a card that left the lane), wait, resume or start."""
        try:
            self.pool.suspend(a.id, self._suspend_metadata(a), writer_stopped=True)
        except MaintenanceHeld:
            raise                       # an open maintenance window: nothing was refused
        except WorkspaceError as e:
            e.suspend_refused = True    # _notice_retained_lease says it on the card
            self._suspend_refused(a, site, e)
            raise
        self._suspend_succeeded(a)

    def _suspend_refused(self, a: Attempt, site: str, e: Exception) -> None:
        """Count one refused snapshot of this card's working copies. The refusal keeps
        the slot leased and the step retries with a growing pause; a slot the runner could not
        capture (an embedded submodule repository) was held for three days with only runner.log
        lines. A store mark, so a restart keeps the streak; status.json carries it
        (``suspend_refusals``) and the fleet alerts on it. A new attempt starts a new streak."""
        try:
            held = self.store.mark(self.agent.name, a.task_id, SUSPEND_REFUSALS)
            try:
                prev = json.loads(held[0]) if held and held[0] else {}
                count = int(prev.get("count", 0)) if prev.get("attempt") == a.id else 0
            except (ValueError, TypeError, AttributeError):
                prev, count = {}, 0
            at = iso()
            streak = {"count": count + 1, "first": (prev.get("first") if count else None) or at, "last": at,
                      "attempt": a.id, "site": site, "error": str(e)[:300]}
            self.store.mark(self.agent.name, a.task_id, SUSPEND_REFUSALS, json.dumps(streak))
        except sqlite3.Error as err:
            log.warning("%s: #%s suspend refusal not counted: %s", self.agent.name, a.task8, err)
            return
        log.warning("%s: #%s snapshot refused %d time(s) in a row (%s), lease retained: %s", self.agent.name,
                    a.task8, streak["count"], site, e)

    def _suspend_succeeded(self, a: Attempt) -> None:
        """The card's working copies were captured and their leases returned: its refusal streak ends."""
        try:
            held = self.store.mark(self.agent.name, a.task_id, SUSPEND_REFUSALS)
            if held and held[0]:
                self.store.mark(self.agent.name, a.task_id, SUSPEND_REFUSALS, "")
        except sqlite3.Error as err:
            log.warning("%s: #%s suspend refusal streak not cleared: %s", self.agent.name, a.task8, err)

    def _suspend_refusal_rows(self) -> list[dict]:
        """The cards whose snapshot was refused lately and whose attempt still holds a slot, for
        status.json (the alert reads ``count``; ``target`` = the slots the attempt still holds, the
        refusal's own text names only the path inside the slot). A slot given back by any path ends
        the report."""
        cutoff = now() - dt.timedelta(seconds=RESTORE_REFUSALS_REPORT_SECONDS)
        try:
            marked = self.store.marked(self.agent.name, SUSPEND_REFUSALS)
        except sqlite3.Error:
            return []
        rows = []
        for task_id, value in sorted(marked.items()):
            try:
                streak = json.loads(value)
                if dt.datetime.fromisoformat(streak["last"]) < cutoff:
                    continue
                held = sorted(self.pool.leased_to(str(streak["attempt"])))
                if not held:
                    continue
                rows.append({"task": task_id[:8], "task_id": task_id, "count": int(streak["count"]),
                             "since": str(streak.get("first", "")), "last": str(streak["last"]),
                             "site": str(streak.get("site", "")), "target": ", ".join(held),
                             "error": str(streak.get("error", ""))})
            except (ValueError, KeyError, TypeError, AttributeError, sqlite3.Error):
                continue
        return rows

    def _step_event(self, a: Attempt, kind: str, detail: str) -> None:
        """Journal a step's failure without failing the tick: the store may be what failed (a locked
        database), and the step's error is already counted and logged. One attempt's step stays
        one attempt's step; every other card of the lane still ticks."""
        try:
            self.store.event(a.id, kind, detail)
        except sqlite3.Error as err:
            log.warning("%s: #%s %s not journaled: %s", self.agent.name, a.task8, kind, err)

    def _notice_retained_lease(self, a: Attempt, what: str, e: Exception) -> None:
        """A capture that keeps the lease fails the same way on every pass until someone repairs
        the worktree or the runner: say so on the card once per attempt (a durable mark, so a
        runner restart does not repeat it), with the finite cause only, never paths or output.
        A refused snapshot (``_suspend_workspaces``) is said whatever step met it: settle and
        prompt-delivery snapshot a card that left the lane, and their refusals said nothing."""
        text = str(e)
        retained = what in ("resume", "workspace-suspend", "ready-workspace-suspend") and "lease retained" in text
        if not (retained or getattr(e, "suspend_refused", False)):
            return
        found = re.search(r"checkpoint: slim capture failed \(([a-z-]+)/([a-z-]+)", text)
        refused = re.match(r"checkpoint: ([a-z][a-z -]* unsupported(?: \([a-z .]+\))?)", text)
        cause = (f"{found.group(1)}/{found.group(2)}" if found else
                 refused.group(1) if refused else "checkpoint")
        key = f"lease_retained_notice:{a.id}"
        said = self.store.mark(a.agent, a.task_id, key)
        if said and said[0] or not self.store.claim(a.agent, a.task_id, key, cause):
            return
        try:
            self.mesh.add_comment(a.task_id, f"[runner] Workspace snapshot keeps failing ({what}: {cause}); the "
                                             "worktree lease is retained and the step is retried with a growing "
                                             "backoff. Nothing is lost; the runner owner must repair the cause.",
                                  key=f"lease-retained|{a.id}")
        except MeshError as err:
            # Not said: release the claim so the next failing pass says it, instead of staying silent.
            self.store.compare_mark(a.agent, a.task_id, key, cause, "")
            log.warning("%s: retained-lease notice on #%s failed: %s", self.agent.name, a.task_id[:8], err)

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
        """Decision comment id that admits THIS agent to one bounded turn on a gated card
        (see gate_owner.py), else "". Looked up on the full task (the feed carries no
        human_gate_info) and cached briefly; ``consume`` re-reads and claims the id for
        ``attempt_id``. A claim is SPENT only once that attempt really ran a turn: a start that
        aborted before launch (workspace full, gate hold, crash) leaves the answer claimable,
        so one decision admits exactly one real turn and is never lost to a failed start."""
        if not task or not task.get("human_gate") or not self.agent.policy.human_gate:
            return ""
        tid = task.get("id") or ""
        cache = self.__dict__.setdefault("_gate_decision_cache", {})
        hit = cache.get(tid)
        if not consume and hit and time.monotonic() - hit[0] < 60:
            did = hit[1]
        else:
            try:
                did = gate_owner.pending_decision(self._task(tid), self.agent_id)
            except MeshError:
                did = ""
            cache[tid] = (time.monotonic(), did)
        if not did:
            return ""
        done = self.store.mark(self.agent.name, tid, gate_owner.MARK)
        if done:
            claimed, _, rest = done[0].partition("|")
            att, _, base = rest.partition("|")
            if claimed == did and self._launched_since(att, base):
                return ""                  # this decision already had its turn
            if consume and claimed == did and att == attempt_id:
                return did                 # our own earlier claim, deferred before launch: still ours
        if consume and not self.store.claim(self.agent.name, tid, gate_owner.MARK,
                                            f"{did}|{attempt_id}|{self._turns_of(attempt_id)}"):
            return ""                      # lost the claim race
        return did

    def _turns_of(self, attempt_id: str) -> int:
        try:
            att = self.store.get(attempt_id) if attempt_id else None
        except Exception:
            return 0
        return int(att.turns) if att else 0

    def _launched_since(self, attempt_id: str, base: str) -> bool:
        """The claiming attempt launched a turn AFTER it claimed (turns above the count at claim time)."""
        try:
            return bool(attempt_id) and self._turns_of(attempt_id) > int(base or 0)
        except ValueError:
            return False

    def _record_launch(self, a: Attempt, resume: bool, delivery: str = "") -> str:
        """Attribution event for every launched turn (``a`` already carries this turn's count): the actual intent, the restart reason (a
        separate axis) and the assignee observed at launch. A foreign assignee is only
        ``unknown`` here: the runner has no proof of a read-only mention. No secrets or prompts.
        ``delivery`` is the launch's prompt token; an unsent end of this launch names the same token."""
        try:
            task = self._task(a.task_id)
            holder = (task.get("assignee_id") or (task.get("assignee") or {}).get("id") or "") if task else ""
        except Exception:
            task, holder = None, ""
        reason = ""
        if not resume:
            # the latest cause recorded since the previous launch of this attempt (durable events)
            reason = "first_start" if a.turns <= 1 else "session_missing"
            for _, kind, detail in self.store.events(a.id):
                if kind == "launch":
                    reason = "session_missing"
                elif kind == "restore_session":
                    reason = json.loads(detail).get("reason", reason)
                elif kind == "ownership_return":
                    reason = json.loads(detail).get("restart_reason") or reason
                elif kind in ("session_missing", "harness_switch", "session_restart"):
                    reason = kind if kind != "session_restart" else (detail or "session_missing")
                elif kind in ("prompt_unsent_reconciled", "prompt_quota_unbound_reconciled"):
                    reason = "prompt_unsent"     # the previous launch never handed its prompt over
        else:
            # a resume is no restart, unless the previous launch of this attempt never handed its prompt
            # over: the kept prompt is retried in the bound session, and a start metric must say so
            for _, kind, _detail in self.store.events(a.id):
                if kind == "launch":
                    reason = ""
                elif kind in ("prompt_unsent_reconciled", "prompt_quota_unbound_reconciled"):
                    reason = "prompt_unsent"
        previous = {}
        if reason == "first_start" and a.mode == "work":
            # A new attempt on a card this lane already worked on is a restart, not a first
            # start; name how the previous attempt ended (315 such starts in a week were unexplained).
            prev = self.store.previous_work(self.agent.name, a.task_id, a.id)
            if prev is not None:
                reason = "new_attempt"
                previous = {"previous_attempt": prev.id, "previous_state": prev.state,
                            "previous_note": (prev.note or "")[:200]}
        self.store.event(a.id, "launch", json.dumps({
            "task": a.task_id, "lane": self.agent.name, "attempt": a.id, "turn": a.turns,
            "intent": "resume" if resume else "start", "restart_reason": reason, **previous,
            "delivery": delivery,
            "workspace_id": (self.me or {}).get("workspace_id") or "",
            "observed_assignee": holder,
            "classification": "owned" if holder and holder == self.agent_id else "unknown",
            "launch_mode": self.launch_mode, "source": "runner_admission"}))
        if previous:
            reason += f" after {previous['previous_state']}" + (f": {previous['previous_note'][:80]}"
                                                                 if previous["previous_note"] else "")
        return reason

    OWNERSHIP_LOSS = "ownership_loss"

    def _note_ownership_loss(self, a: Attempt, task: dict | None) -> None:
        """The attempt ends because the card left this lane: keep what a later return of the card to
        this same lane needs to decide, with a stated reason, whether the native session may be kept
        (``_ownership_return_verdict``). Only ids and observed state, no prompts or tokens."""
        if not a.turns:
            return                        # never ran a turn: nothing to carry or explain
        holder = (task.get("assignee_id") or (task.get("assignee") or {}).get("id") or "") if task else ""
        status = self.cats.category(task) if task else ""
        # a decision request is closed (done) when answered and may be reopened by its asker with the next
        # question, which keeps the session (``decision_request_reopened``): the pool keeps its slots aside
        # for that return as for any card that may come back (``WorkspacePool._returning_sources``)
        request = DECISION_REQUEST_LABEL in (((task or {}).get("labels")) or [])
        note = {"task": a.task_id, "lane": self.agent.name, "attempt": a.id, "turn": a.turns,
                "session_id": a.session_id, "harness": a.harness, "cwd": str(self.agent.profile_dir),
                "workspaces": list(a.workspaces), "observed_assignee": holder, "observed_status": status,
                "decision_request": request, "source": "runner_settle"}
        if a.workspaces and (status not in ("done", "cancelled") or status == "done" and request):
            # A preferred slot alone carries no git state: a different task can reuse it before
            # this card returns. Snapshot while this attempt still owns its leases, never by
            # inspecting an old path after release. Reuse the ordinary WAIT checkpoint protocol.
            proc = self.procs.get(a.id)
            if proc is not None:
                proc.poll()
            if group_alive(a.pid, a.stamp):
                raise WorkspaceError("ownership checkpoint: writer group still alive; lease retained")
            self._suspend_workspaces(a, "ownership")
            note["checkpointed"] = True
        self.store.mark(self.agent.name, a.task_id, self.OWNERSHIP_LOSS, json.dumps(note))
        self.store.event(a.id, self.OWNERSHIP_LOSS, json.dumps({k: v for k, v in note.items() if k != "session_id"}))

    def _previous_workspaces(self, a: Attempt) -> dict[str, str]:
        """repo name -> the working copy this lane's previous attempt on the card held, from the ownership-loss
        note. A card that comes back (a review returned, a decision request reopened, a status roundtrip) can
        continue its session only on the same paths (``_ownership_return_verdict``); its old slots are usually
        free by then, but the pool hands out the first free slot. Asking for the old ones first keeps the
        paths, and with them the session. Only a preference among this pool's free slots: a slot that is
        leased, held or gone is not taken, and the start then is a fresh one as before."""
        raw = self.store.mark(self.agent.name, a.task_id, self.OWNERSHIP_LOSS)
        try:
            note = json.loads(raw[0]) if raw and raw[0] else {}
        except ValueError:
            return {}
        if not isinstance(note, dict) or not note.get("attempt") or note.get("attempt") == a.id:
            return {}
        repos = {r.name for r in self.lane_repos}
        return {Path(p).parent.name: p for p in note.get("workspaces") or []
                if isinstance(p, str) and Path(p).parent.name in repos}

    def _ownership_checkpoints(self, a: Attempt, task: dict) -> list[dict]:
        """Adopt a completed owner's snapshots before any fresh lease. Legacy loss notes without
        snapshots retain their path preference; a reused old path is never treated as a snapshot."""
        raw = self.store.mark(self.agent.name, a.task_id, self.OWNERSHIP_LOSS)
        try:
            note = json.loads(raw[0]) if raw and raw[0] else {}
        except ValueError:
            return []
        if (not isinstance(note, dict) or not note.get("checkpointed")
                or not note.get("attempt") or note["attempt"] == a.id):
            return []
        reopened = (note.get("observed_status") == "done"
                    and DECISION_REQUEST_LABEL in (task.get("labels") or []))
        if note.get("observed_status") in ("done", "cancelled") and not reopened:
            return []
        source_rows, source = self.pool._checkpoint_rows(note["attempt"]), self.store.get(note["attempt"])
        if not self.pool._checkpoint_rows(a.id) and (
                not source_rows or (source is not None and sorted(r["source"] for r in source_rows)
                                    != sorted(source.workspaces))):
            # Nothing whole is left to adopt (an older checkpoint pass removed all or some of the
            # snapshots): refusing would refuse forever. Start from the preferred paths as a legacy note does, say it on the card.
            note["checkpointed"], note["checkpoint_lost"] = False, a.id
            self.store.mark(self.agent.name, a.task_id, self.OWNERSHIP_LOSS, json.dumps(note))
            log.warning("%s: #%s ownership snapshots of %s are gone; starting on its previous paths",
                        self.agent.name, a.task8, note["attempt"])
            self._comment(a.task_id, "The working-copy snapshots of this card's previous run are gone; it "
                                     "starts on its previous paths. Uncommitted work may be lost: check the "
                                     "branch and the MR before going on.",
                          key=f"ownership-snapshots-lost|{note['attempt']}")
            return []
        names = {}
        if self.access.mesh:
            from .checkpoint_admission import repository_names
            names = repository_names(source_rows,
                [*self.cfg.host_repositories, *self.agent.repos], self.lane_repos,
                self.pool._checkpoints(), self.pool.repos, self.pool.env)
        elif {r["repo"] for r in source_rows} - {r.name for r in self.lane_repos}:
            raise InventoryError("ownership checkpoint: repository no longer admitted")
        return self.pool.adopt_checkpoints(note["attempt"], a.id, repo_names=names)

    TURN_CAP_CARRY = "turn_cap_carry"

    def _turn_cap_carry(self, task_id: str, attempt_id: str = "") -> tuple[frozenset[str], dict[str, str]]:
        """(attempts whose held slots the next start of the card inherits, repo name -> path) after a
        turn-cap continuation (``_turn_cap``). The continued attempt ends and its slots are released;
        one with uncommitted work (an unfinished merge, staged edits, ignored state) is held under the
        old attempt, and a plain lease would give the fresh session a clean slot instead and strand the
        card's work. The session is new, the paths are the same: the start asks
        for them and takes such a held slot as it is.

        Valid until a later attempt of the card launches (the launch spends the mark). Attempts that
        ended before their first turn (a start refused after its lease) pass the slot on: their held
        slots are inherited too. A card closed in between is not started, and the dead-slot pass
        archives the slot as before (``_dead_slot_reason``); a slot it freed is only a preferred path."""
        raw = self.store.mark(self.agent.name, task_id, self.TURN_CAP_CARRY)
        try:
            note = json.loads(raw[0]) if raw and raw[0] else {}
        except ValueError:
            return frozenset(), {}
        if not isinstance(note, dict) or not note.get("attempt") or note["attempt"] == attempt_id:
            return frozenset(), {}
        lane = [b for b in self.store.on_task(task_id) if b.agent == self.agent.name and b.id != attempt_id]
        ids = [b.id for b in lane]
        if note["attempt"] not in ids:
            return frozenset(), {}
        capped, later = lane[ids.index(note["attempt"])], lane[ids.index(note["attempt"]) + 1:]
        if capped.state != "completed" or any(b.turns or b.state not in FINISHED_ATTEMPT for b in later):
            return frozenset(), {}
        repos = {r.name for r in self.lane_repos}
        paths = {Path(p).parent.name: p for p in note.get("workspaces") or []
                 if isinstance(p, str) and Path(p).parent.name in repos}
        return frozenset([capped.id, *(b.id for b in later)]), paths

    def _carry_fits(self, task_id: str) -> bool:
        """The worktree pool is full, but a start of this card needs no free slot where it inherits its
        own held one (``_turn_cap_carry``): a pool full of held work would otherwise hold the very
        starts that continue that work until the dead-slot pass archives it."""
        carried_from, carried = self._turn_cap_carry(task_id)
        if not carried_from or self.pool.disk_hold():
            return False
        return all(not self.pool.full(r.name) or self.pool.inheritable(carried.get(r.name), carried_from)
                   for r in self.lane_repos)

    def _ownership_return_verdict(self, a: Attempt, task: dict) -> tuple[str, str, dict]:
        """(session to keep or "", reason, loss note) for the first turn of an attempt admitted after
        this lane's previous attempt on the card ended by ownership/status loss. No record: a real
        first start ("" , "").

        The lane's own session is kept whenever it can be continued: same harness, native root and
        writable paths, and the card was not closed in between. That covers a status-only roundtrip
        (``ownership_return_same_lane``) and a card that another agent held meanwhile and gave back
        (``ownership_return_other_owner``): a review returned with remarks is the common case, and the
        author answering it in the session that wrote the change needs the reviewer's words, not a cold
        re-read of the whole card. What the other holder did is new to the session and the start prompt
        says so. A card that went to done or cancelled starts fresh: that work was closed, a reopening
        is new work. The one exception is a decision request answered (done) and reopened by its asker
        with the next question (``decision_request_reopened``): it is the same conversation, and the
        addressee who answers a series of questions on one card needs what it already read, not a cold
        start per question. Every refusal carries its own reason."""
        raw = self.store.mark(self.agent.name, a.task_id, self.OWNERSHIP_LOSS)
        try:
            note = json.loads(raw[0]) if raw and raw[0] else {}
        except ValueError:
            note = {}
        if not isinstance(note, dict) or not note.get("attempt") or note.get("attempt") == a.id:
            return "", "", {}
        prev = self.store.get(note["attempt"])
        if prev is None or prev.state != "completed" or prev.task_id != a.task_id or prev.agent != a.agent:
            return "", "ownership_return", note
        sid = note.get("session_id") or ""
        if not sid:
            return "", "session_missing", note
        # the harness this turn runs on is the routed one (set by the start's env build); a new
        # attempt still carries the lane's native harness until the spawn applies the route
        if note.get("harness") != self._routed_harness or note.get("cwd") != str(self.agent.profile_dir):
            return "", "cwd_or_harness_changed", note
        reopened_request = (note.get("observed_status") == "done"
                            and DECISION_REQUEST_LABEL in ((task or {}).get("labels") or []))
        if note.get("observed_status") in ("done", "cancelled") and not reopened_request:
            return "", "ownership_return", note                # a terminal card in between
        # the session may go on while every working copy it knew is leased to it again at the same path;
        # copies added since (another repository joined the card's scope) are new to it and the start
        # prompt names them. A path it knew and no longer holds is where it would write into other work.
        if not set(note.get("workspaces") or []).issubset(a.workspaces):
            return "", "path_changed", note
        if reopened_request:
            return sid, "decision_request_reopened", note
        if note.get("observed_assignee") not in ("", self.agent_id):
            return sid, "ownership_return_other_owner", note
        return sid, "ownership_return_same_lane", note

    PARK_PREFIX = "park:"

    @classmethod
    def _park_label(cls, task: dict | None) -> str:
        """The card's ``park:*`` label, or "". The start path holds such a card (static_skip_reason);
        the turn end and the resume path read the same label, so a parked card is never run again by
        an ``↻ NEXT``, a reprompt or a wake."""
        for label in (task or {}).get("labels") or []:
            if isinstance(label, str) and label.startswith(cls.PARK_PREFIX):
                return label
        return ""

    def _park(self, a: Attempt, task: dict, label: str, where: str) -> None:
        """Close the attempt of a parked card and keep its session for the return: the loss note is the
        one a status roundtrip writes, so removing the label lets the ordinary start resume the same
        session once (``_ownership_return_verdict``). Not a missing outcome: parking is the outcome."""
        self._note_ownership_loss(a, task)
        self.store.event(a.id, "parked", json.dumps({"label": label, "at": where}))
        log.info("%s: #%s held: label %s (%s: attempt closed, session kept)", self.agent.name, a.task8, label, where)
        self._finish(a, "completed", f"parked: label {label}")

    def _schedule_hold_reason(self, a: Attempt, task: dict | None, owner_turn: bool = False) -> str:
        """``start_after <when>`` (the start path's own words, ``start_after_hold``) while the card carries
        a future start_after that no wait of this runner set, else "". The start path holds such a card;
        the turn end, the resume path and the start after checkout read the same date, so a card someone
        scheduled is not run before its date by an ``↻ NEXT``, a reprompt, a wake or a selection that read
        the card before the date was written. The runner's own time wait (this attempt's,
        another attempt's, or one whose clear is still being retried; the moment and, when known, the
        receipt of its write, ``same_schedule``) is no hold: its end takes it back.
        ``owner_turn``: the turn is a gate owner's answer (``_gate_decision``), which the start path admits
        past a schedule too."""
        if not task:
            return ""
        reason = start_after_hold(dict(task, _gate_decision="admitted" if owner_turn else None), now())
        if not reason:
            return ""
        if own_schedule_of(task, a.wait) or self.effects.runner_schedule_of(a.task_id, task):
            return ""
        return reason

    def _schedule_hold(self, a: Attempt, task: dict, reason: str, where: str) -> None:
        """Close the attempt of a card held by someone's future start_after and keep its session, as
        ``_park`` does for a label: the card keeps its status, nothing is cleared or counted, and after
        the date the ordinary start resumes the same session once (``_ownership_return_verdict``)."""
        self._note_ownership_loss(a, task)
        self.store.event(a.id, "schedule_held", json.dumps({"reason": reason, "at": where}))
        log.info("%s: #%s held: %s (%s: attempt closed, session kept)", self.agent.name, a.task8, reason, where)
        self._finish(a, "completed", f"held: {reason}")

    def _handed_back(self, task: dict | None) -> bool:
        """The attempt ended with the task in the work statuses for this agent: assigned to it, or
        with no assignee at all (a move_task to todo without assignee_id clears it).
        A task assigned to another agent is not a hand-back."""
        if not task:
            return False
        assignee = task.get("assignee_id") or (task.get("assignee") or {}).get("id")
        return assignee in (self.agent_id, None, "") and self.cats.category(task) in WORKING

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
        """Give the Mesh checkout back. A definitive answer (2xx, or 403/404/409: already released
        or taken over) forgets the token. A transport failure (timeout, 5xx, ...) does NOT: Mesh may
        still hold the lease, and without the token it can be neither released nor replaced until it
        expires, so the token moves to a per-task ``release_pending`` mark that ``retry_releases``
        and the next checkout of the task use."""
        if not a.checkout.get("token"):
            return
        lease = {"token": a.checkout["token"], "generation": a.checkout.get("generation"),
                 "session_id": a.checkout.get("session_id", a.id), "request_id": a.checkout.get("request_id", "")}
        try:
            self._send_release(a.task_id, lease)
        except MeshError as e:
            first = now()
            ttl = dt.timedelta(minutes=self.cfg.checkout_ttl_minutes + 1)   # last heartbeat was at most now
            self._write_pending(a.task_id, dict(lease, attempt=a.id, tries=0, first_at=iso(first),
                                                next_at=iso(first + dt.timedelta(seconds=RELEASE_RETRY_SECONDS[0])),
                                                deadline=iso(first + ttl), last_reason=str(e)[:200]))
            self.store.event(a.id, "release_pending", str(e))
            log.warning("%s: release #%s failed (%s); token kept, retrying", self.agent.name, a.task8, e)
        self._withdraw_fence(a)
        self.store.update(a, checkout={})

    # ------------------------------------------------------------------ checkout fence
    def _fence(self) -> checkout_fence.FenceDir:
        """This lane's fence directory; disabled by ``[runner] checkout_fence = false``."""
        root = checkout_fence.default_dir() if self.cfg.checkout_fence else None
        return checkout_fence.FenceDir(root, self.agent_id)

    def _publish_fence(self, a: Attempt) -> bool:
        """Write the attempt's lock and the task's current ``input_revision`` for the MCP. False when the
        fence is on and the file could not be written: the turn must not start unfenced (fail closed).
        An unreadable ``input_revision`` only leaves the revision out."""
        fence = self._fence()
        if not fence.enabled or not a.checkout.get("token"):
            return True
        revision = None
        try:
            task = self._task(a.task_id) or {}
            revision = task.get("input_revision") if type(task.get("input_revision")) is int else None
        except MeshError as e:
            log.info("%s: #%s input_revision not read (%s); fence without it", self.agent.name, a.task8, e)
        try:
            fence.publish(a.task_id, a.id, a.checkout, revision, turn=a.turns + 1)
        except (OSError, ValueError) as e:
            log.warning("%s: #%s fence file not written (%s): start held", self.agent.name, a.task8, e)
            self.store.event(a.id, "fence_publish_failed", f"{type(e).__name__}: {e}"[:300])
            return False
        self.store.event(a.id, "fence_published", json.dumps(
            {"generation": a.checkout.get("generation"), "input_revision": revision, "turn": a.turns + 1}))
        return True

    def _withdraw_fence(self, a: Attempt) -> None:
        try:
            self._fence().withdraw(a.task_id, a.id)
        except (OSError, ValueError) as e:
            log.warning("%s: #%s fence file not removed: %s", self.agent.name, a.task8, e)

    def _sweep_fences(self) -> None:
        """Once per process: drop fence files of attempts that no longer hold their lock (a crash)."""
        if self._fence_swept or not self.agent_id:
            return
        self._fence_swept = True
        active = {a.task_id: a.id for a in self.store.by_state(self.agent.name, ACTIVE) if a.checkout.get("token")}
        try:
            removed = self._fence().sweep(active)
        except OSError as e:
            log.warning("%s: fence sweep: %s", self.agent.name, e)
            return
        if removed:
            log.info("%s: fence files of ended attempts removed: %s", self.agent.name,
                     ", ".join(t[:8] for t in removed))

    def _holding(self, task_id: str) -> Attempt | None:
        for a in self.store.by_state(self.agent.name, ACTIVE):
            if a.task_id == task_id and a.checkout.get("token"):
                return a
        return None

    def _fence_headers(self, task_id: str) -> dict:
        """Headers of the lock this lane holds on ``task_id`` for the Runner's own writes ({} when none).
        The Runner's notes never send ``input_revision``: a banner is not the agent's result."""
        if not self.cfg.checkout_fence:
            return {}
        a = self._holding(task_id)
        return checkout_fence.headers(a.checkout) if a is not None else {}

    def _fence_refused(self, task_id: str, code: str, body) -> None:
        """Mesh refused one of the Runner's own fenced writes."""
        a = self._holding(task_id)
        if a is None or code != checkout_fence.LOCK_LOST:
            return
        task = self._safe_task(a.task_id)
        why = self._lock_loss_reason(a, task, body)
        self._lock_lost(a, why, task)
        current = self.store.get(a.id)
        if self._settling != a.id:
            return
        if current is None or current.state not in ACTIVE:
            raise LockLost(f"checkout lost: {why}")       # settle() stops: nothing more under this attempt
        if not current.checkout:
            # the lock went with the card (review, or the turn's own command): this settle pass stops at the
            # refused write; the next one reads the card again and settles it without the fence
            raise LockLost(f"checkout released ({why}): settled again on the next tick")

    def _safe_task(self, task_id: str) -> dict | None:
        try:
            return self._task(task_id)
        except MeshError:
            return None

    def _lock_loss_reason(self, a: Attempt, task: dict | None, body=None) -> str:
        """Why the lock is gone, from the task as Mesh shows it now (one line, no secrets)."""
        ctx = (body or {}).get("context") if isinstance(body, dict) else None
        if isinstance(ctx, dict) and ctx.get("reassigned"):
            return "reassigned: the card was given to another assignee while the turn ran"
        if not task:
            return "lock gone; the card could not be read"
        assignee = task.get("assignee_id") or (task.get("assignee") or {}).get("id")
        holder = task.get("checked_out_by")
        if assignee and assignee != self.agent_id:
            return "reassigned: the card was given to another assignee while the turn ran"
        if holder == self.agent_id and task.get("checkout_session_id") != a.checkout.get("session_id", a.id):
            return ("self-checkout: the card was checked out again under this agent's identity "
                    "(same identity, new lock), not by the Runner")
        if holder and holder != self.agent_id:
            return "taken over: another holder has the lock"
        return "released or expired: nobody holds the lock this turn worked under"

    def _lock_lost(self, a: Attempt, why: str, task: dict | None = None) -> None:
        """The lock of the running attempt is gone and the card is not closed: stop the turn. Nothing more
        is written under this attempt; settle ends it with ``why`` (see ``_lock_loss_stop``).
        ``task``: the card as Mesh shows it now, when the caller read it."""
        if self._lock_loss_stop(a) is not None:
            return                                   # already stopping this turn
        own = self._released_by_own_turn(a)
        if own is None:
            return                                   # Mesh unreadable: keep the token, ask again next beat
        if own:
            # The turn's own command (wait_for, finish_task, hand_off) let the lock go in Mesh while a
            # child of the session still runs: the turn has its outcome, settle reads it. Not a lost lock.
            self.store.event(a.id, "checkout_released_by_turn", own)
            self._withdraw_fence(a)
            self.store.update(a, checkout={})
            return
        if self._left_to_review(a, task):
            # Handed over, not taken: the work card is in review (the agent's own move_task, or Mesh moving
            # a parent whose last subtask closed, which lets the lock go too). The turn ends on its own and
            # settle completes it as a card that left the working statuses.
            self.store.event(a.id, "checkout_released_by_review", why)
            self._withdraw_fence(a)
            self.store.update(a, checkout={})
            return
        log.warning("%s: #%s lock lost (%s): stopping the turn", self.agent.name, a.task8, why)
        self.store.event(a.id, "checkout_lost", why)
        self.store.event(a.id, "lock_lost_stop", json.dumps({"turn": a.turns, "why": why}))
        self.emit("lock_lost_stop", a, reason=why)
        self._withdraw_fence(a)
        self.store.update(a, checkout={})
        if a.state == "running" and self._settling != a.id:
            if a.pid and group_alive(a.pid, a.stamp):
                self.store.event(a.id, "kill", f"checkout lost: {why}")
                self._kill(a)
                if isinstance(self.adapter_for(a.harness), interactive.InteractiveAdapter):
                    self._close_window(a)
            return              # settle (the next tick) ends it with ``why``
        # not running, or settle() is ending this turn now: the attempt ends here
        self._finish(a, "failed", f"checkout lost: {why}", lock_lost=True)

    def _left_to_review(self, a: Attempt, task: dict | None) -> bool:
        """A work turn's card is in ``review`` now, whoever is its assignee."""
        return a.mode == "work" and bool(task) and self.cats.category(task) == "review"

    def _released_by_own_turn(self, a: Attempt) -> str | None:
        """The kind and id of a turn command of this agent, recorded in Mesh since this turn started, that
        released the lock (``MESH_RELEASED_ROWS``); "" when there is none; None when Mesh could not be read."""
        started = ""
        for at, kind, _ in reversed(self.store.events(a.id)):
            if kind == "fence_published":
                started = at
                break
        start = parse_time(started or self._turn_wall_start(a))
        try:
            rows = self.mesh.turn_outcomes(a.task_id)
        except MeshError as e:
            return "" if e.status in (404, 405, 501) else None
        except OSError:
            return None
        for row in rows:
            at = parse_time(row.get("created_at"))
            if at is None or (start is not None and at <= start):
                break                                    # newest first: the rest predate this turn
            if row.get("agent_id") == self.agent_id and row.get("kind") in self.MESH_RELEASED_ROWS:
                return f"{row.get('kind')}:{row.get('id') or ''}"
        return ""

    def _lock_loss_stop(self, a: Attempt) -> str | None:
        """The reason the current turn was stopped for a lost lock, if it was. Keyed by the turn number:
        the delivery acknowledgement of the same turn may record ``running`` again after the stop."""
        for _, kind, detail in reversed(self.store.events(a.id)):
            if kind != "lock_lost_stop":
                continue
            try:
                row = json.loads(detail)
            except ValueError:
                continue
            if isinstance(row, dict) and row.get("turn") == a.turns:
                return str(row.get("why") or "")
            return None
        return None

    def _fence_refusals(self, a: Attempt) -> list:
        try:
            return self._fence().refusals(a.task_id, a.id, since=self._turn_wall_start(a), turn=a.turns)
        except (OSError, ValueError):
            return []

    def _watch_fence(self, a: Attempt) -> None:
        """Each tick for a running turn: a fenced write the agent's MCP saw refused for a lost lock
        stops the turn now, not at the next heartbeat."""
        if not self.cfg.checkout_fence or not a.checkout.get("token"):
            return
        lost = [r for r in self._fence_refusals(a) if r.code == checkout_fence.LOCK_LOST]
        if lost:
            task = self._safe_task(a.task_id)
            if task is not None and self.cats.category(task) in ("done", "cancelled"):
                return                               # closed: the heartbeat's closed path stops it
            body = {"context": {"reassigned": True}} if any(r.reassigned for r in lost) else None
            self._lock_lost(a, self._lock_loss_reason(a, task, body), task)

    # Mesh turn-outcome rows whose command released the caller's checkout in the same step: wait_for,
    # ask_agent and ask_human record a "wait" row, finish_task and hand_off a done/review/handoff row.
    # Only continue_next ("next") keeps the lease.
    MESH_RELEASED_ROWS = frozenset({"wait", "done", "review", "handoff"})

    def _forget_lease_mesh_released(self, a: Attempt, outcome: Outcome | None) -> None:
        """Drop the token of a lease Mesh already released with the turn's own command.

        Whatever the runner does with the outcome next, that token is dead. A path that puts the
        attempt back to ``ready`` (a wait sent back, a correction turn) must make the resume
        acquire a new lease for the same session: ``_resume_one`` acquires only when the attempt
        carries no token, so a kept dead token resumed the session without a checkout and every
        turn command it called got 409."""
        row_kind = str(((outcome.typed if outcome is not None else None) or {}).get("kind") or "")
        if row_kind not in self.MESH_RELEASED_ROWS or not a.checkout.get("token"):
            return
        self.store.event(a.id, "checkout_released_by_mesh", row_kind)
        self._withdraw_fence(a)
        self.store.update(a, checkout={})

    @staticmethod
    def _window_mark(value: str, attempt_id: str) -> dict | None:
        try:
            held = json.loads(value) if value else None
        except ValueError:
            return None
        if not isinstance(held, dict) or held.get("attempt") != attempt_id or parse_time(held.get("since")) is None:
            return None
        return held

    def _no_outcome_window(self, a: Attempt) -> dt.datetime | None:
        """Start of the turn this attempt's pending correction is for, while no settle has read the
        turn outcomes since that turn was settled as "no outcome"; None otherwise."""
        if a.no_outcome <= 0:
            return None
        row = self.store.mark(self.agent.name, a.task_id, NO_OUTCOME_WINDOW)
        held = self._window_mark(row[0] if row else "", a.id)
        return parse_time(held["since"]) if held else None

    def _close_no_outcome_window(self, a: Attempt) -> None:
        row = self.store.mark(self.agent.name, a.task_id, NO_OUTCOME_WINDOW)
        if row and row[0]:
            self.store.mark(self.agent.name, a.task_id, NO_OUTCOME_WINDOW, "")

    def _late_outcome(self, a: Attempt, task: dict) -> bool:
        """Before the correction of a turn settled as "no outcome" is issued: a turn command the session
        recorded after that settle (an interactive session goes on when a background command it started
        finishes) is that turn's outcome. It is acted on like any outcome read at a settle, so a lease Mesh
        released with it is forgotten and no correction runs on it; one this runner cannot act on keeps the
        correction, naming what was recorded. True when the resume stops here: the outcome was acted on
        (the next tick resumes whatever it left ready), or Mesh could not be read and the resume is retried."""
        window = self._no_outcome_window(a)
        if window is None:
            return False
        typed = self._typed_outcome(a, window)
        if typed is TYPED_UNREADABLE:
            self._set_resume_hold(a, time.monotonic() + GATE_HOLD_SECONDS,
                                  "turn outcomes unreadable on Mesh; the correction waits")
            self._log_hold("resume", a.task8, "turn outcomes unreadable on Mesh; the correction waits")
            return True
        if typed is None:
            return False
        if (a.wait or {}).get("interactive_prompt_intent") and not self._retire_proven_unsent_intent(a):
            return False                         # the correction may have reached the session: its settle reads the window
        outcome, at = typed
        self.store.event(a.id, "late_typed_outcome",
                         f"{str((outcome.typed or {}).get('kind') or '')}:{outcome.kind}"[:200])
        log.info("%s: #%s a turn command (%s) was recorded after the turn settled without an outcome; "
                 "it is that turn's outcome", self.agent.name, a.task8, outcome.kind)
        self._close_no_outcome_window(a)
        self._settle_outcome(a, task, TurnResult(), self._comments(a.task_id), OutcomeRead(outcome, at, "typed"),
                             late=True)
        return True

    def _send_release(self, task_id: str, lease: dict) -> None:
        self.mesh.release(Checkout(task_id, lease["token"], lease.get("generation"), "",
                                   lease.get("session_id", ""), lease.get("request_id", "")))

    def _read_pending(self, task_id: str) -> dict | None:
        row = self.store.mark(self.agent.name, task_id, RELEASE_PENDING)
        try:
            data = json.loads(row[0]) if row and row[0] else None
        except ValueError:
            data = None
        return data if isinstance(data, dict) and data.get("token") else None

    def _write_pending(self, task_id: str, data: dict | None) -> None:
        self.store.mark(self.agent.name, task_id, RELEASE_PENDING, json.dumps(data) if data else "")

    def _retry_release(self, task_id: str, pend: dict, forced: bool = False) -> bool:
        """One more try of a pending release, at most once per backoff step unless ``forced``.
        True when the record is gone (Mesh answered definitively, or the lease must have expired)."""
        t = now()
        if not forced and (parse_time(pend.get("next_at")) or t) > t:
            return False
        tries = int(pend.get("tries") or 0) + 1
        try:
            self._send_release(task_id, pend)
        except MeshError as e:
            reason = str(e)[:200]
            if (parse_time(pend.get("deadline")) or t) <= t:
                self._write_pending(task_id, None)
                log.warning("%s: release #%s still failing: %s; lease expired by now, giving up after %d tries",
                            self.agent.name, task_id[:8], reason, tries)
                return True
            step = RELEASE_RETRY_SECONDS[min(tries, len(RELEASE_RETRY_SECONDS) - 1)]
            if reason != pend.get("last_reason"):
                log.warning("%s: release #%s still failing: %s", self.agent.name, task_id[:8], reason)
            self._write_pending(task_id, dict(pend, tries=tries, last_reason=reason,
                                              next_at=iso(t + dt.timedelta(seconds=step))))
            return False
        self._write_pending(task_id, None)
        log.info("%s: release #%s retried: ok (try %d)", self.agent.name, task_id[:8], tries)
        return True

    def retry_releases(self) -> None:
        """Each tick: resend the releases that failed on the wire, on their own backoff."""
        for task_id in list(self.store.marked(self.agent.name, RELEASE_PENDING)):
            pend = self._read_pending(task_id)
            if pend is None:
                self._write_pending(task_id, None)       # unreadable record: nothing to retry with
                continue
            try:
                self._retry_release(task_id, pend)
            except Exception as e:                       # never cost the rest of the tick
                log.warning("%s: release retry #%s: %s", self.agent.name, task_id[:8], e)

    def _pending_checkout(self, a: Attempt) -> tuple[str, str] | None:
        """(session_id, request_id) of an acquire whose answer was lost, if one is remembered for this task."""
        row = self.store.mark(self.agent.name, a.task_id, CHECKOUT_PENDING)
        try:
            data = json.loads(row[0]) if row and row[0] else {}
        except ValueError:
            data = {}
        if isinstance(data, dict) and data.get("session_id") and data.get("request_id"):
            return str(data["session_id"]), str(data["request_id"])
        return None

    def _acquire(self, a: Attempt) -> bool:
        """Take the Mesh checkout idempotently across a lost response.

        Mesh treats a repeat POST with the same holder, session_id and request_id on a live checkout
        as a replay and returns the original lease and token. A POST whose answer never arrived
        (timeout, 5xx) may still have created the checkout, so its (session_id, request_id) is
        written down BEFORE the request, kept on an ambiguous failure and sent again on the next
        acquire of this task, even from a later attempt. Any other answer is definitive and
        forgets it; a refused replay (the lease was released or expired) is retried once with
        fresh ids."""
        pending = self._pending_checkout(a)
        flushed = False
        for _ in range(3):
            replay = pending is not None
            session_id, request_id = pending or (a.id, str(uuid.uuid4()))
            self.store.mark(self.agent.name, a.task_id, CHECKOUT_PENDING,
                            json.dumps({"session_id": session_id, "request_id": request_id}))
            try:
                co = self.mesh.checkout(a.task_id, session_id, request_id, self.cfg.checkout_ttl_minutes)
            except MeshError as e:
                self.store.event(a.id, "checkout_refused", str(e))
                if e.status == 0 or e.status == 408 or e.status >= 500:
                    log.warning("%s: checkout #%s answer lost (%s); the next acquire replays request %s",
                                self.agent.name, a.task8, e, request_id[:8])
                    return False                  # may exist on the server: keep the ids
                held = self._read_pending(a.task_id) if e.status == 409 and not flushed else None
                if held is not None:
                    # Mesh still holds the lease whose release never got through: release it with
                    # the kept token, then ask again in this same tick.
                    flushed = True
                    if self._retry_release(a.task_id, held, forced=True):
                        continue
                self.store.mark(self.agent.name, a.task_id, CHECKOUT_PENDING, "")
                if replay and e.status == 409:
                    pending = None                # the old lease is gone, or never was ours: start over
                    continue
                return False
            # Persist the lease first: until the token is on the attempt, the pending ids are the
            # only way back to it (a crash or a failed update here must not lose both).
            self.store.update(a, checkout={"token": co.token, "generation": co.generation,
                                           "session_id": co.session_id, "request_id": co.request_id})
            self.store.mark(self.agent.name, a.task_id, CHECKOUT_PENDING, "")
            if self._read_pending(a.task_id) is not None:
                self._write_pending(a.task_id, None)      # a new lease: the old token is dead for good
            return True
        return False

    def _finish(self, a: Attempt, state: str, note: str = "", report: bool = False,
                lock_lost: bool = False, emit: bool = True) -> None:
        self._release_gate(a, state)            # no-op unless a gate is still held (crash paths)
        if a.wait and a.mode != source_review.MODE:
            wait = dict(a.wait)
            self.effects.on_end(a, wait, f"the attempt is {state}", close_request=False)
        if not lock_lost and a.mode != source_review.MODE:
            # a lost lock: the card may be another holder's now; its decision and runtime state are not ours
            self.effects.close_terminal_decision(a)
            self.effects.clear_state(a.task_id)
        if a.mode != source_review.MODE:
            self.effects.taken(a.task_id)          # nothing of a skip state is left to clear
        self._release_checkout(a)
        try:
            kept = self.pool.release(a.id)
        except WorkspaceError as e:
            kept = [("?", f"release failed: {e}")]
        if kept:
            note = (note + "; " if note else "") + "worktrees: " + ", ".join(f"{p} ({r})" for p, r in kept)
        self.life.to(a, state, note=note[:1000])
        self.procs.pop(a.id, None)
        if emit:                                  # emit=False: the caller writes this event itself
            self.emit(state, a, note=note[:300])
        self._obs_home.pop(a.id, None)
        self._lane_route.pop(a.id, None)
        self._neurohub_admits.pop(a.id, None)
        if self.observations is not None:
            self.observations.attempt_ended(a.id, state)
        if report and a.mode != source_review.MODE and state == "completed" and a.turns and self.cfg.completion_comment:
            self._comment(a.task_id, self._completion_line(a)[len("[runner] "):], key=f"completion|{a.id}")

    def _observe_start(self, a: Attempt, adapter, native_argv: list[str], env: dict) -> None:
        """A turn was launched: tell the execution view which route it runs. Never fails a launch."""
        try:
            from .execution_observations import launch_route
            if not self.observations.bound(self.agent_id):
                return                            # no catalog binds this lane: nothing Mesh would accept
            project = self._obs_project.get(a.task_id)
            if not project:
                task = self._task(a.task_id) or {}
                project = str(task.get("project_id") or "")
                if project:
                    self._obs_project[a.task_id] = project
            base = getattr(adapter, "base", adapter)
            profile_model = base.profile_model() if a.harness == "codex" and hasattr(base, "profile_model") else ""
            self.observations.turn_started(a.id, a.task_id, self.agent_id, a.harness,
                                           launch_route(a.harness, list(native_argv), profile_model or ""),
                                           project_id=project or None)
        except Exception as e:                    # telemetry never touches the attempt
            log.debug("%s: execution observation start skipped: %s", self.agent.name, type(e).__name__)

    def _keep_launch_home(self, a: Attempt, env: dict) -> None:
        """The HOME/CODEX_HOME a turn launched with (nothing else of its env): where Codex wrote the
        rollout the settled turn's model is read from."""
        self._obs_home[a.id] = {k: env[k] for k in ("HOME", "CODEX_HOME") if isinstance(env.get(k), str)}

    def _observed_turn(self, a: Attempt, r: TurnResult) -> tuple[dict, str]:
        """``(context, source)``: the model the harness itself recorded for the turn (Claude's stream,
        Codex's turn_context), never the configured one."""
        if a.harness == "codex":
            codex = self.adapter_for("codex")
            ctx = getattr(codex, "base", codex).observed_context(r.session_id or a.session_id,
                                                                  self._obs_home.get(a.id) or {})
            return ctx or {}, "adapter_turn_context"
        return ({"model": r.model} if r.model else {}), "adapter_stream"

    def _sync_profile_runtime(self, a: Attempt, r: TurnResult, observed: tuple[dict, str] | None = None) -> None:
        """A turn settled: the lane's directory entry (agent_type/model) shows the harness and model it
        actually ran on (``profile_runtime``). One report on a change, none otherwise; never fails a turn,
        a failed report is tried again after the next turn."""
        try:
            if not self._lane_route.get(a.id, False):
                return                            # the card's own harness, or a launch this process never saw
            ctx, _ = observed if observed is not None else self._observed_turn(a, r)
            patch = profile_runtime.profile_patch(self.me, a.harness, (ctx or {}).get("model"))
            if not patch:
                return
            self.mesh.report_runtime(patch)
            self.me = {**(self.me or {}), **patch}
            log.info("%s: profile follows the runtime of #%s: %s", self.agent.name, a.task_id[:8],
                     ", ".join(f"{k}={v}" for k, v in sorted(patch.items())))
        except Exception as e:                    # the directory never touches the attempt
            log.warning("%s: profile runtime sync skipped: %s", self.agent.name, str(e)[:200] or type(e).__name__)

    def _observe_settle(self, a: Attempt, r: TurnResult, observed: tuple[dict, str] | None = None) -> None:
        """A turn settled: the model the harness itself recorded for it (Claude's stream, Codex's
        turn_context), never the configured one."""
        try:
            ctx, source = observed if observed is not None else self._observed_turn(a, r)
            self.observations.turn_settled(a.id, ctx, "waiting", source)
        except Exception as e:
            log.debug("%s: execution observation settle skipped: %s", self.agent.name, type(e).__name__)

    def _report_spend(self, a: Attempt, r: TurnResult) -> float | None:
        """The turn's tokens and cost on the agent's Mesh record, as the queue feeder reported
        them for its lanes (Mesh cost views read these). Never fails a settle. Returns the session
        cost base so the API ledger charges the same increment.
        Claude's cost and ``modelUsage`` are session totals on a resumed turn: the turn reports
        their increment over the session's previous turn (``spend`` and ``turn_cost``)."""
        turn = f"{a.id}:{a.turns}"
        if r.cost_is_turn:
            cost, u, base = r.cost_usd, r.usage, None
        else:
            cost, u, base = spend.turn_spend(self.store, self.agent.name, a.task_id, a.id,
                                             r.session_id or a.session_id, turn, r.cost_usd, r.model_usage, r.usage)
        if not self.cfg.session_reports:
            return base
        done = self.store.mark(self.agent.name, a.task_id, "spend")
        if done and done[0] == turn:
            return base                         # settle ran again for this turn (retry, restart)
        keyed = self.cfg.idempotency_keys
        if not keyed:
            # no key: marked BEFORE the post, a lost report is better than a double count
            self.store.mark(self.agent.name, a.task_id, "spend", turn)
        # Claude's cache buckets are additional input; Codex's cached_input_tokens
        # is already included in input_tokens. Missing primary counters stay unknown.
        inputs = [u.get("input_tokens"), u.get("cache_read_input_tokens", 0),
                  u.get("cache_creation_input_tokens", 0)]
        tokens_in = sum(int(v) for v in inputs) if all(v is not None for v in inputs) else None
        tokens_out = int(u["output_tokens"]) if u.get("output_tokens") is not None else None
        model = r.model or a.harness
        # no provider price (interactive Claude, Codex, Kimi, ZCode): the tokens at the model's list
        # tariff; a model without one stays unknown. A provider price was already turned into a delta.
        if cost is None:
            cost = pricing.estimate(u, model, self.cfg.prices)
        # the turn fields only when configured: without them the call and the body are as before
        fields = self._turn_fields(a, r, turn, u) if self.cfg.spend_report_turn_fields else None
        extra = {"turn": fields} if fields else {}
        try:
            self.mesh.session_report(a.task_id, tokens_in, tokens_out, model, cost, report_id=turn, **extra)
        except MeshError as e:
            log.warning("%s: session report #%s: %s", self.agent.name, a.task8, e)
            if keyed and (e.status in (0, 429) or e.status >= 500):
                return base                     # unmarked: the next settle sends it again, same key
        if keyed:
            # keyed: marked AFTER Mesh answered, so a restart before the answer resends the same key
            # and Mesh counts it once
            self.store.mark(self.agent.name, a.task_id, "spend", turn)
        return base

    def _turn_fields(self, a: Attempt, r: TurnResult, turn: str, usage: dict) -> dict | None:
        """The spend report's turn fields (turn_usage.py). Only durable evidence: the launch record of
        this attempt and turn (another turn's record says nothing about this one) and the turn log's
        last write. Kept on first use, so a resend of the report (same Idempotency-Key, which Mesh
        binds to the body) carries the same fields. Never fails the report."""
        try:
            kept = self.store.mark(self.agent.name, a.task_id, "spend_turn")
            try:
                kept = json.loads(kept[0]) if kept and kept[0] else {}
            except ValueError:
                kept = {}
            if isinstance(kept, dict) and kept.get("turn") == turn and isinstance(kept.get("fields"), dict):
                return kept["fields"]
            got = self.store.mark(self.agent.name, a.task_id, "turn_launch")
            try:
                launch = json.loads(got[0]) if got and got[0] else {}
            except ValueError:
                launch = {}
            if not isinstance(launch, dict) or launch.get("attempt") != a.id or launch.get("turn") != a.turns:
                launch = {}
            try:
                ended = Path(a.log_path).stat().st_mtime if a.log_path else None
            except OSError:
                ended = None
            fields = turn_usage.turn_fields(turn, usage, r.model, a.harness, launch, ended)
            self.store.mark(self.agent.name, a.task_id, "spend_turn", json.dumps({"turn": turn, "fields": fields}))
            return fields
        except Exception as e:                      # the tokens and cost still go
            log.warning("%s: #%s turn fields skipped: %s", self.agent.name, a.task8, type(e).__name__)
            return None

    def _completion_line(self, a: Attempt) -> str:
        """Same shape as the long-standing completion comments cost tools parse."""
        cost, out_tok, cache_rd, tok_in = 0.0, 0, 0, 0
        results = []
        for log_path in sorted(self.log_dir().glob(f"{a.id}.turn*.jsonl"), key=_turn_number):
            parts = log_path.name.split(".")              # <id>.turn<n>[.<harness>].jsonl
            harness = parts[-2] if len(parts) == 4 else a.harness
            results.append(self.adapter_for(harness).parse(log_path))
        base_for = lambda sid: spend.attempt_base(self.store, self.agent.name, a.task_id, a.id, sid)  # noqa: E731
        for turn_cost, u in spend.attempt_spend(results, base_for):
            cost += turn_cost or 0.0
            out_tok += int(u.get("output_tokens") or 0)
            cache_rd += int(u.get("cache_read_input_tokens") or u.get("cached_input_tokens") or 0)
            tok_in += int(u.get("input_tokens") or 0)
        started = parse_time(a.created_at) or now()
        minutes = max(1, int((now() - started).total_seconds() // 60))
        head = f"[runner] ✅ completed in ~{minutes}m · session={a.session_id[:8]} · {a.turns} turns · "
        if a.harness == "codex":
            return head + f"codex · in {tok_in / 1000:.1f}k tok, cached {cache_rd / 1000:.1f}k, out {out_tok / 1000:.1f}k"
        if not cost and self.launch_mode == "interactive":
            return head + f"interactive · out {out_tok / 1000:.1f}k tok, cache_rd {cache_rd / 1e6:.1f}M"
        return head + f"~${cost:.2f} notional (out {out_tok / 1000:.1f}k tok, cache_rd {cache_rd / 1e6:.1f}M)"

    # ------------------------------------------------------------------ turns
    def _auth_profile_id(self, harness: str, env: dict[str, str]) -> str:
        if harness == "claude":
            return auth.profile_id(env, self.agent.profile_dir)
        if harness == "codex":
            adapter = self.adapter_for("codex")
            adapter = getattr(adapter, "base", adapter)     # the interactive wrapper keeps the real adapter here
            return auth.codex_profile_id(env, str(getattr(adapter, "profile", "") or ""))
        if harness == "agy":
            return auth.agy_profile_id(env)
        account = neurohub.account_ref(harness, env)
        return hashlib.sha256(f"neurohub:{account}".encode()).hexdigest()[:32] if account else ""

    def _auth_blocked(self, a: Attempt, env: dict[str, str]) -> str:
        routed = self._routed_harness
        profile = self._auth_profile_id(routed, env)
        unknown = self.store.mark(self.agent.name, a.task_id, "auth_unknown")
        try:
            unknown = json.loads(unknown[0]) if unknown and unknown[0] else {}
        except ValueError:
            unknown = {}
        unrecorded = unknown.get("profile", "") if isinstance(unknown, dict) and unknown.get("attempt") == a.id else ""
        return (unrecorded if routed in AUTH_HARNESSES and unrecorded and auth.held(self.store, unrecorded) else
                profile if profile and auth.held(self.store, profile) else "")

    def _writer_launch_env(self, a: Attempt, env: dict[str, str],
                           expect: tuple[str, ...]) -> dict[str, str]:
        """Export a non-secret carrier of this attempt's checked-out writer.

        Caller/profile environment is never authority. The publisher must still
        verify the live Mesh checkout and its own identity before any write.
        Read after the pre-spawn fence; a released/replaced local checkout must
        not leak an earlier writer into a later turn.
        """
        env = {k: v for k, v in env.items()
               if k not in ("MESH_RUNNER_TASK", "MESH_RUNNER_LANE")
               and not k.startswith("MESH_RUNNER_CHECKOUT_")}
        current = self.store.get(a.id)
        if (not current or current.agent != self.agent.name or a.agent != current.agent
                or current.task_id != a.task_id or current.state not in expect
                or current.checkout != a.checkout):
            return env
        co = current.checkout or {}
        generation = co.get("generation")
        if (not isinstance(co.get("token"), str) or not co["token"]
                or type(generation) is not int or generation < 1
                or any(not isinstance(co.get(k), str) or not co[k]
                       for k in ("request_id", "session_id"))):
            return env
        env.update(MESH_RUNNER_TASK=current.task_id, MESH_RUNNER_LANE=self.agent.name,
                   MESH_RUNNER_CHECKOUT_GENERATION=str(generation),
                   MESH_RUNNER_CHECKOUT_REQUEST=co["request_id"],
                   MESH_RUNNER_CHECKOUT_SESSION=co["session_id"])
        return env

    def _launch_ready(self, a: Attempt, env: dict[str, str], expect: tuple[str, ...]) -> bool:
        """Filesystem observation only; no child, provider call or new attempt on a hold."""
        adapter = self.adapter_for(self._routed_harness)
        binary = adapter.binary
        additional_binaries = ()
        required_files = (Path(__file__).with_name("spawn_gate.py"),)
        additional_binaries = (sys.executable,)
        if isinstance(adapter, interactive.InteractiveAdapter):
            # argv[0] is the Python driver; it later execs tmux and the wrapped harness.
            binary = adapter.python
            additional_binaries = (adapter.base.binary, adapter.tmux)
            required_files = (interactive.DRIVER,)
        observation = launch_readiness.check(
            binary, self.agent.profile_dir, env,
            additional_binaries=additional_binaries, required_files=required_files)
        key = "launch_readiness_hold"
        previous = self.store.mark(self.agent.name, a.task_id, key)
        if observation.state in ("ready", "exec-required"):
            if previous and previous[0]:
                try:
                    held = json.loads(previous[0])
                except (ValueError, TypeError):
                    held = {}
                if held.get("state") == "exec-denied":
                    # Static success cannot erase an authoritative exec refusal.
                    # Only changed executable/cwd facts permit one ordinary retry.
                    if held.get("fingerprint") == observation.fingerprint:
                        self._release_gate(a, "launch-readiness-held")
                        self._release_checkout(a)
                        self._set_resume_hold(a, time.monotonic() + GATE_HOLD_SECONDS,
                                              str(held.get("reason") or "launch readiness denied"))
                        return False
                    return True  # clear only after the actual Popen succeeds
                self.store.mark(self.agent.name, a.task_id, key, "")
                self.store.event(a.id, "launch_readiness_restored", observation.fingerprint)
            return True
        return self._hold_launch_readiness(a, observation, expect)

    def _hold_launch_readiness(self, a, observation, expect):
        key = "launch_readiness_hold"
        previous = self.store.mark(self.agent.name, a.task_id, key)
        value = json.dumps(dataclasses.asdict(observation), sort_keys=True)
        note = "launch readiness " + observation.state + ": " + observation.reason
        # An unchanged local hold writes no repeated state/event on normal admission.
        if not previous or previous[0] != value or a.state != "ready" or a.note != note:
            if not self.life.to_ready(a, marks={key: value}, expect=expect,
                                     pid=0, stamp="", note=note):
                return False
            self.store.event(a.id, "launch_readiness_held", observation.state + ":" + observation.reason)
        self._release_gate(a, "launch-readiness-held")
        self._release_checkout(a)
        self._set_resume_hold(a, time.monotonic() + GATE_HOLD_SECONDS, note)
        return False

    def _hold_task_env(self, a: Attempt, note: str, expect: tuple[str, ...]) -> None:
        self._neurohub_admits.pop(a.id, None)
        self._release_gate(a, "task-env-held")
        self._release_checkout(a)
        if self.life.to_ready(a, expect=expect, pid=0, stamp="", note=note):
            self._set_resume_hold(a, time.monotonic() + GATE_HOLD_SECONDS, note)
            self._log_hold("task environment", a.task8, note)

    def _neurohub_text_scope(self, a: Attempt, task: dict, env: dict) -> bool:
        """The operator's fresh exact-card pilot grant permits only empty Git scope.

        The account hook validates the private grant's lane, card, harness and expiry.
        Labels alone never grant this scope. An unreadable intent holds this card,
        and existing repository evidence is retained for ordinary recovery.
        """
        harness = self._routed_harness
        if (harness not in neurohub.PROVIDERS or not self.agent.api_optin
                or not neurohub.account_ref(harness, env) or env.get(neurohub.PILOT_VAR) != "1"):
            return False
        if (env.get("MESH_RUNNER_TASK") != a.task_id or task.get("id") != a.task_id
                or env.get("MESH_RUNNER_LANE") != self.agent.name
                or not neurohub.route_generation(env)):
            raise TaskEnvHeld("NeuroHub text scope requires a fresh exact-card pilot grant")
        labels = task.get("labels")
        if (a.mode != "work" or not isinstance(labels, list)
                or not all(isinstance(label, str) for label in labels)
                or "runner:workspace-required" in labels):
            raise TaskEnvHeld("NeuroHub text scope refuses a repository-required request")
        try:
            links = self.mesh.vcs_links(a.task_id)
        except (MeshError, OSError):
            raise TaskEnvHeld("NeuroHub text scope requires readable repository intent") from None
        if not isinstance(links, list) or links:
            raise TaskEnvHeld("NeuroHub text scope requires empty repository intent")
        if (a.workspaces or self.pool.leased_to(a.id) or self.pool._checkpoint_rows(a.id)
                or self._previous_workspaces(a) or self._turn_cap_carry(a.task_id, a.id)[1]
                or any(previous.agent == self.agent.name and previous.id != a.id
                       and (self.pool.leased_to(previous.id) or self.pool._checkpoint_rows(previous.id))
                       for previous in self.store.on_task(a.task_id))):
            raise TaskEnvHeld("NeuroHub text scope refuses existing repository evidence")
        return True

    def _workspace_free_candidate(self, task: dict, mode: str) -> bool:
        """A full Git pool must not hide an exact-card text pilot from admission.

        This only admits a candidate to the normal start gates. The fresh scope
        check after reserve and checkout still decides whether any lease is allowed.
        """
        if metadata_only(task, mode):
            return True
        if mode != "work" or not self.agent.api_optin:
            return False
        try:
            env = self._read_env(task.get("id", ""))
        except (RuntimeError, OSError, subprocess.SubprocessError):
            return False
        harness = env.get(HARNESS_VAR) or self.agent.harness
        return bool(neurohub.account_ref(harness, env) and env.get(neurohub.PILOT_VAR) == "1"
                    and neurohub.route_generation(env) and env.get("MESH_RUNNER_TASK") == task.get("id")
                    and env.get("MESH_RUNNER_LANE") == self.agent.name)

    def _neurohub_route_changed(self, a: Attempt, env: dict) -> bool:
        """A paid reservation cannot authorize a different profile or generation."""
        gate = self._gate_of(a)
        if (gate.get("RES_TASK_ROUTE") not in neurohub.PROFILE_REFS
                and gate.get("RES_PROFILE") not in neurohub.PROFILE_REFS
                and a.id not in self._neurohub_admits):
            return False
        account = neurohub.account_ref(self._routed_harness, env)
        generation = neurohub.route_generation(env)
        profile = f"{account}/api"
        return (not account or not generation or gate.get("RES_PROFILE") != profile
                or gate.get("RES_TASK_ROUTE") != profile or gate.get("RES_TASK_ROUTE_GENERATION") != generation)

    def _spawn(self, a: Attempt, prompt_text: str, resume: bool, expect: tuple[str, ...],
               first_prompt=None, before_spawn=None, env=None, prompt_is_complete=False,
               handoff_guard=None) -> bool:
        try:
            env = self._fresh_env(a.task_id, reason="resume" if resume else "start") if env is None else env
        except TaskEnvHeld as exc:
            self._hold_task_env(a, str(exc), expect)
            return False
        if self._neurohub_route_changed(a, env):
            self._hold_task_env(a, NEUROHUB_ROUTE_CHANGED, expect)
            return False
        if not self._launch_ready(a, env, expect):
            return False
        try:
            issued = [self.pool.issue(a.id, p) for p in a.workspaces]
        except WorkspaceError as exc:
            log.warning("%s: #%s workspace issue refused: %s", self.agent.name, a.task8, exc)
            self._release_gate(a, "workspace-issue-held")
            self._release_checkout(a)
            self.store.update(a, pid=0, stamp="", note=str(exc)[:200])
            self._set_resume_hold(a, time.monotonic() + GATE_HOLD_SECONDS, str(exc)[:200])
            return False
        workspaces = [Path(p) for p in issued]
        if resume and issued != list(a.workspaces) and not prompt_is_complete:
            prompt_text += ("\n[runner] The sole writable checkout(s) for this task are now "
                            + json.dumps(issued) + ". Use only these physical paths; the earlier paths "
                            + json.dumps([p for p, i in zip(a.workspaces, issued) if p != i])
                            + " are aliases of them and are not available to you.\n")
        routed = self._routed_harness
        lane_route = not getattr(self, "_card_routed", False) and routed not in neurohub.PROVIDERS
        fresh_admit = self._neurohub_admits.pop(a.id, None)
        if routed in neurohub.PROVIDERS:
            account = neurohub.account_ref(routed, env)
            route_bound = bool(self.agent.api_optin and account and env.get(neurohub.PILOT_VAR) == "1"
                               and neurohub.route_generation(env))
            reservation = self._neurohub_reservation(a, self._gate_of(a))
            if not route_bound:
                refusal = "requires per-lane API opt-in and scoped pilot route"
            elif not reservation or reservation != fresh_admit:
                refusal = "requires a consumed server reservation for the exact paid profile"
            elif a.workspaces:
                refusal = "native CLI requires empty repository scope"
            else:
                refusal = ""
                try:
                    self._neurohub_text_scope(a, self._task(a.task_id), env)
                except (TaskEnvHeld, MeshError) as exc:
                    refusal = str(exc)
            if refusal:
                note = f"NeuroHub launch held: {refusal}"
                self.store.event(a.id, "api_refused", "neurohub_not_admitted")
                self._release_gate(a, "api-held")
                self._release_checkout(a)
                self.life.to_ready(a, pid=0, stamp="", note=note)
                self._set_resume_hold(a, time.monotonic() + GATE_HOLD_SECONDS, note)
                return False
            api_route = None
        else:
            api_route = self._api_route(a, routed)
        if api_route is False:
            return False
        # an API turn is its own auth profile (the key's presence, never its value, is fingerprinted)
        auth_env = api_mode.fingerprint_env(env) if api_route else env
        profile = self._auth_profile_id(routed, auth_env)
        blocked = self._auth_blocked(a, auth_env)
        if blocked:
            self._authentication_failed(a, blocked, current_route=True)
            return False
        if self._harness_held(a, routed):
            return False
        if self._start_refusal_held(a, routed):
            return False
        # Recheck under the Runner's existing single state-directory owner, after
        # workspace/auth checks and before changing session or durable outbox.
        if handoff_guard is not None and not handoff_guard():
            raise RuntimeError("legacy unsent handoff evidence changed before spawn")
        if routed != a.harness and (routed == self.agent.harness or routed in self.alt_adapters):
            if resume and a.session_id:
                if first_prompt is None:
                    raise RuntimeError(f"routed to {routed}; this resume cannot start a new session")
                # a session cannot move between harnesses: the task continues in a new one
                log.info("%s: #%s moves %s -> %s; new session", self.agent.name, a.task8, a.harness, routed)
                self.store.event(a.id, "harness_switch", f"{a.harness}->{routed}")
                previous_wake = a.wake_text
                self.store.update(a, harness=routed, session_id="")
                resume, prompt_text = False, (first_prompt() + "\n\n[runner] Continue the existing task after a harness switch. "
                    + "Inspect the existing workspaces and preserve completed work.\n" + previous_wake)
            else:
                self.store.update(a, harness=routed)
            a = self.store.get(a.id) or a
        adapter = self.adapter_for(a.harness)
        if resume and a.session_id and first_prompt is not None and (over := self._context_overheated(a)):
            # The session's context grew past the limit in one call; resuming it would
            # resend all of it on every call. The task continues in a new session, in this very turn, with
            # the card's context of a fresh start and the event that woke it.
            log.info("%s: #%s session %s carried %s tokens of context in one call (limit %s); new session",
                     self.agent.name, a.task8, a.session_id[:8], over.get("peak"), over.get("limit"))
            self.store.event(a.id, "context_rotation", json.dumps(over))
            self.store.event(a.id, "session_restart", "context_rotation")
            self.store.mark(self.agent.name, a.task_id, self.CONTEXT_ROTATE_MARK, "")
            self.store.update(a, session_id="")
            a = self.store.get(a.id) or a
            resume, prompt_text = False, (first_prompt() + "\n\n[runner] The event that resumed this card, "
                                          "now continued in this fresh session:\n" + prompt_text)
        guard_file = self._path_guard_launch(a) if resume and a.session_id else ""
        if guard_file is None:
            # The session's working copies moved and nothing on this launch would refuse the old paths
            # (headless, another harness, the map not written): it must not continue that session.
            if first_prompt is None:
                raise RuntimeError("moved working copies: this resume cannot carry the path guard")
            log.info("%s: #%s session %s moved and this launch has no path guard; new session",
                     self.agent.name, a.task8, a.session_id[:8])
            self.store.event(a.id, "session_restart", "path_changed")
            self.store.update(a, session_id="")
            a = self.store.get(a.id) or a
            resume, prompt_text, guard_file = False, first_prompt(), ""
        turn_name = f"{a.id}.turn{a.turns + 1}"
        log_path = self.log_dir() / f"{turn_name}.{a.harness}.jsonl"
        if a.harness in neurohub.PROVIDERS and log_path.exists():
            # A typed refusal restores the prior turn count. Keep that launch's log as
            # durable evidence and give the new child an empty stream of its own.
            log_path = self.log_dir() / f"{turn_name}-retry{uuid.uuid4().hex}.{a.harness}.jsonl"
        sid = a.session_id or (str(uuid.uuid4()) if adapter.session_id_known_upfront else "")
        # taken before the snapshot: a source that lands between the read and the spawn is not 'read'
        source_read_at = iso()
        comments = self._comments(a.task_id)
        anchor = self._anchor(comments)
        effort_choice = self._effort_choice(a, comments)

        def build_argv() -> list[str]:
            argv = (adapter.resume_argv if resume else adapter.start_argv)(
                sid, self.agent.profile_dir, workspaces)
            return self._with_override_marks(adapter, argv, a.task_id, a.harness)

        argv = build_argv()
        if disk_reason := self.pool.disk_hold():
            self._disk_hold_attempt(a, reason=disk_reason)
            return False
        if resume and sid:
            try:
                note = adapter.prepare_resume(sid, self.agent.profile_dir, env)
            except OSError as e:
                note = f"could not carry the session over: {e}"
            if note:
                self.store.event(a.id, "session_carry", note[:200])
                log.info("%s: #%s %s", self.agent.name, a.task8, note)
            try:
                known = adapter.session_known(sid, self.agent.profile_dir, env)
            except OSError:
                known = True
            if not known and first_prompt is not None:
                # The account the lane runs on now holds no copy of the session and none could be
                # carried after an account switch. Resuming would fail with "No conversation found";
                # the task continues in a new session instead,
                # in this very turn, with the same first prompt a fresh start gets.
                log.info("%s: #%s session %s not found under the routed account; new session",
                         self.agent.name, a.task8, sid[:8])
                self.store.event(a.id, "session_missing", sid[:8])
                self.store.update(a, session_id="")
                a = self.store.get(a.id) or a
                resume, prompt_text = False, first_prompt()
                sid = str(uuid.uuid4()) if adapter.session_id_known_upfront else ""
                argv = build_argv()
        # Every launched prompt (first start, resume, no-session, retry) carries the freshly proven state of this
        # attempt's scoped admission; a persisted retry prompt may hold a stale permissive copy, so drop it first.
        prompt_text = git_index_admission.strip(prompt_text) + self._git_index_notice(a)
        alias_prefix = '[runner] Explicit pool aliases: '
        prompt_text = '\n'.join(line for line in prompt_text.split('\n') if not line.startswith(alias_prefix))
        prompt_text += self._pool_alias_notice(a, issued, alias_prefix)
        scope = self.store.mark(self.agent.name, a.task_id, RECEIPT_KEY)
        if (not workspaces and metadata_receipt(scope[0] if scope else None, a.id)
                and not self.pool.leased_to(a.id)):
            if reason := self.pool.disk_hold():
                self._release_gate(a, "disk-held")
                self._release_checkout(a)
                self.life.to_ready(a, pid=0, stamp="", note=reason)
                self._set_resume_hold(a, time.monotonic() + GATE_HOLD_SECONDS, reason)
                return False
            try:
                sandboxed = read_only(self._task(a.task_id))
            except MeshError:
                sandboxed = True
            if not prompt_is_complete:
                prompt_text += metadata_instructions(sandboxed)
            if sandboxed:
                try:
                    argv = adapter.read_only_argv(argv, env)  # enforced by the harness, not only the prompt
                except NotImplementedError:
                    # This harness cannot prove confinement: the turn waits for a
                    # harness that can, it never runs with write tools on a read-only promise
                    reason = f"{a.harness} cannot run a read-only metadata turn"
                    self._release_gate(a, "read-only-unavailable")
                    self._release_checkout(a)
                    self.life.to_ready(a, pid=0, stamp="", note=reason)
                    self._set_resume_hold(a, time.monotonic() + GATE_HOLD_SECONDS, reason)
                    return False
        # Session preparation may have consumed free space.
        # Check again before the durable authorization callback or writer creation.
        if disk_reason := self.pool.disk_hold():
            self._disk_hold_attempt(a, reason=disk_reason)
            return False
        # Memory and load too, read now: the tick's cached reading may be 30 s old, a resume never asks the
        # tick's gate, and a session started into an exhausted swap or an overloaded CPU does not take its
        # prompt in time. After a hold the ramp spaces the starts. Same hold as disk: nothing changes on
        # the card, and the tick's start loop stops at it.
        held, hold_for = "", GATE_HOLD_SECONDS
        weight = self._ramp_weight(a.task_id, resuming="ready" in expect)
        if self.memgate.check(fresh=True):
            held = "host short of memory (%s)" % self.memgate.describe()
        elif self.loadgate.check(fresh=True):
            held = "host overloaded (%s)" % self.loadgate.describe()
        elif not self.ramp.admit(a.task_id, weight):
            held = "host ramping up after a hold (%s)" % self.ramp.describe()
            if weight > 0:
                hold_for = self.ramp.interval      # a wait root asks again at the next slot, its claim stands
        if held:
            log.info("%s: #%s start held: %s", self.agent.name, a.task8, held)
            self._start_held = True
            self._disk_hold_attempt(a, hold_for, reason=held)
            return False
        # The turn's lock for the agent's own Mesh MCP, rewritten before the prompt can reach a session:
        # a resumed session writes with this attempt's lock and this turn's input_revision. Not written:
        # the turn does not start (it would run unfenced); the start is held like a disk hold and retried.
        if not self._publish_fence(a):
            self._release_gate(a, "fence-held")
            self._release_checkout(a)
            self.store.update(a, pid=0, stamp="", note="start held: checkout fence file not written")
            self._set_resume_hold(a, time.monotonic() + GATE_HOLD_SECONDS,
                                  "start held: checkout fence file not written")
            return False
        interactive_driver = isinstance(adapter, interactive.InteractiveAdapter)
        if profile:
            # Record the actual launch environment, not the lane's later route. A turn
            # can finish after another task has changed the lane's active profile.
            self.store.mark(self.agent.name, a.task_id, "auth_launch",
                            json.dumps({"attempt": a.id, "turn": a.turns + 1, "profile": profile,
                                        "account": neurohub.account_ref(routed, auth_env) or
                                                   auth.account_label(routed, auth_env, self.agent.profile_dir)}))
        # The spend report's launch facts of this turn (turn_usage.py): when it started and the account
        # and billing mode of the environment it actually runs with. Recorded for every harness.
        started_at = iso()
        try:
            facts = turn_usage.launch_facts(routed, auth_env, api_route.account if api_route else "",
                                            self.cfg.account_refs, self.agent.profile_dir)
        except Exception as e:                      # a label never costs the turn its launch
            log.warning("%s: #%s turn launch facts skipped: %s", self.agent.name, a.task8, type(e).__name__)
            facts = {}
        self.store.mark(self.agent.name, a.task_id, "turn_launch", json.dumps(
            {"attempt": a.id, "turn": a.turns + 1, "started_at": started_at, **facts}))
        self.store.mark(self.agent.name, a.task_id, "turn_work", self._work_digest(a))
        native_grant = None
        if (a.wait or {}).get("native_packet"):
            try:
                if not resume or a.harness != "codex" or sid != a.session_id:
                    raise native_result_wait.Refused("native receiver requires the exact Codex resume")
                with native_result_config.paths(self.cfg) as native:
                    if native.journal is None:
                        raise native_result_wait.Refused("native_result_dir is not configured")
                    prompt_text, native_grant = native_result_resume.prepare_prompt(
                        native_result_wait.Ledger(native.journal),
                        dataclasses.asdict(a), self._task(a.task_id), self.agent_id, env,
                        prompt_text, complete=prompt_is_complete)
            except (native_result_wait.Refused, OSError) as exc:
                self._hold_native(a, str(exc))
                return False
        pending_wait = dict(a.wait or {})
        if native_grant is not None:
            pending_wait["native_grant"] = native_grant
        # Persist the outbox before any child exists. Registration is not delivery.
        intent = {"version": 1, "token": uuid.uuid4().hex, "turn": a.turns + 1,
                  "log_path": str(log_path), "source_read_at": source_read_at,
                  "sha256": hashlib.sha256(prompt_text.encode()).hexdigest(), "prompt": prompt_text,
                  "resume": resume, "workspaces": list(a.workspaces), "harness": a.harness,
                  "kind": "interactive" if interactive_driver else "headless", "session_id": sid,
                  "start_fp": self._start_fingerprint(a.harness, a.task_id),
                  "prior": {key: getattr(a, key) for key in
                            ("turns", "session_id", "log_path", "turn_started_at", "source_read_at")}}
        # Journal first: a crash between the two writes leaves an orphan journal that no intent
        # names (harmless), never an intent without a journal that recovery cannot classify.
        interactive.write_delivery(interactive.agent_dir(self.cfg.state_dir, self.agent.name), a.id,
                                   {"version": 1, "token": intent["token"], "sha256": intent["sha256"],
                                    "phase": "reserved"})
        if not self.life.to_starting(a, expect=expect,
                                     wait={**pending_wait, "interactive_prompt_intent": intent}):
            return False
        expect = ("starting",)

        def registered(proc):
            self.procs[a.id] = proc
            spawn_wait = dict(a.wait or {})
            try:
                ok = self.life.to_running(a, marks={}, expect=expect, wait=spawn_wait,
                                       pid=proc.pid, stamp=proc_stamp(proc.pid),
                                       log_path=str(log_path), session_id=sid, turns=a.turns + 1,
                                       turn_started_at=anchor,
                                       source_read_at="",
                                       wake_text=a.wake_text, leader_done_at="", note="")
            except Exception:
                interrupt_group(proc.pid, signal.SIGTERM)
                self.procs.pop(a.id, None)
                raise
            if not ok:   # the attempt changed under us: do not leave an untracked writer behind
                interrupt_group(proc.pid, signal.SIGTERM)
                self.procs.pop(a.id, None)
                raise RuntimeError("attempt state changed while starting; session stopped")

        launch_env = self._writer_launch_env(a, env, expect)
        if routed in neurohub.PROVIDERS and (launch_env.get("MESH_RUNNER_TASK") != a.task_id
                or launch_env.get("MESH_RUNNER_LANE") != self.agent.name
                or launch_env.get("MESH_RUNNER_CHECKOUT_GENERATION") != str(a.checkout.get("generation"))):
            return self._deny_launch(a, intent, pending_wait, "neurohub_writer_changed")
        # Codex hands its MCP children an allowlisted env: name the carrier for the Mesh MCP.
        # Before the probe, so the observed argv is the one Popen receives.
        argv = adapter.with_runner_env(argv, launch_env)
        if intent:
            launch_env["_MESH_RUNNER_PROMPT_INTENT"] = intent["token"]
            launch_env["_MESH_RUNNER_PROMPT_SHA256"] = intent["sha256"]
        if guard_file and resume:
            launch_env[interactive.PATH_GUARD_ENV] = guard_file     # the driver installs the guard from it
        probed = self._probe_adapter(a.harness) is not None
        expected = ""
        if probed:
            early = self._launch_obs.get(a.task_id)
            if early and early[2].available:
                expected = early[2].account_ref
            if not interactive_driver:
                # The supervisor observes the exact native argv/env/cwd it is about to Popen (transport
                # variables already removed) and refuses exec on anything but a matching available answer.
                launch_env["_MESH_RUNNER_LAUNCH_PROBE"] = json.dumps(
                    {"argv": launch_probe.helper_command(self.agent.launch_probe_command,
                                                            self.agent.launch_probe_version),
                     "version": self.agent.launch_probe_version})
                if expected:
                    launch_env["_MESH_RUNNER_LAUNCH_EXPECT"] = expected
        api_attempt = ""
        if api_route:
            # the key goes into this process's environment only: not argv, not a log, not a mark
            try:
                launch_env = api_mode.turn_env(launch_env, api_mode.read_key(
                    self._api_cfg().credentials[api_route.credential_ref]))
            except api_mode.Refused as exc:
                self.store.event(a.id, "api_refused", exc.reason)
                return self._deny_launch(a, intent, pending_wait, exc.reason)
            argv = api_mode.with_budget(argv, min(self._api_cfg().pools[p].run for p in api_route.pools))
            api_attempt = f"{a.id}:turn{intent['turn']}"
        if not interactive_driver and a.harness == "claude":
            argv = headless_acceptance.claude_argv(argv,
                interactive.agent_dir(self.cfg.state_dir, self.agent.name), a.id, intent)
        # Last recheck before any native child: a hold/revocation that landed after admission denies.
        from . import access_recovery
        if access_recovery.held(self.store, self.agent.name, a.task_id):
            return self._deny_launch(a, intent, pending_wait, "access_hold")
        if self.paused():                               # a pause that landed during admission/preparation
            return self._deny_launch(a, intent, pending_wait, "op_pause", hold=False)
        if probed:
            # Observe the exact snapshot BEFORE any one-time reservation (before_spawn) is consumed; the
            # supervisor repeats it on the real Popen arguments (a late change still cannot start native).
            transport = ("_MESH_RUNNER_PROMPT_INTENT", "_MESH_RUNNER_PROMPT_SHA256",
                         "_MESH_RUNNER_LAUNCH_PROBE", "_MESH_RUNNER_LAUNCH_EXPECT", interactive.PATH_GUARD_ENV)
            try:
                # Interactive Codex: the driver execs the tail after "--" in tmux, so that tail is the
                # native argv; the env is exactly what the driver receives.
                context = launch_probe.build_context(
                    interactive.native_tail(argv) if interactive_driver else argv,
                    {k: v for k, v in launch_env.items() if k not in transport
                     and not (api_attempt and k == api_mode.KEY_VAR)}, self.agent.profile_dir)
                obs = launch_probe.observe(launch_probe.helper_command(
                    self.agent.launch_probe_command, self.agent.launch_probe_version), context,
                    version=self.agent.launch_probe_version)
            except (ValueError, OSError):
                obs = launch_probe.unknown(launch_probe.LOCAL["invalid"])
            if (interactive_driver and not obs.available and obs.status != "quota_blocked"
                    and not self._quota_admission_required(a)):
                # Evidence the helper cannot prove (e.g. an argv form it does not know yet) must not
                # pause an ordinary interactive start forever; without a capacity proof to feed it is
                # simply not carried and the launch proceeds as before. A blocked quota still denies.
                obs = None
            if obs is not None and (not obs.available or (expected and obs.account_ref != expected)):
                return self._deny_launch(a, intent, pending_wait,
                                         obs.reason if not obs.available else "snapshot_identity_mismatch")
        if self.paused():                               # ... or during the (slow) probe: before any reservation
            return self._deny_launch(a, intent, pending_wait, "op_pause", hold=False)
        if api_attempt:
            # admission of money: the spend pool's budget, reserved before any child exists
            try:
                self._api_ledger().reserve(api_attempt, api_route.pools)
            except api_mode.Refused as exc:
                log.warning("%s: #%s API turn refused: %s", self.agent.name, a.task8, exc.reason)
                self.store.event(a.id, "api_refused", exc.reason)
                return self._deny_launch(a, intent, pending_wait, exc.reason)
        reserved = False
        try:                                # from the reservation on, any failure before a child returns it
            if api_attempt:
                self.store.mark(self.agent.name, a.task_id, "api_spend", json.dumps(
                    {"attempt": a.id, "key": api_attempt, "profile": api_route.profile, "pools": list(api_route.pools)}))
                self.store.event(a.id, "api_admitted", json.dumps(
                    {"profile": api_route.profile, "role": api_route.role, "pools": list(api_route.pools),
                     "turn": intent["turn"]}))
            if before_spawn:
                before_spawn()     # reservation may consume input only after the durable outbox exists
                reserved = True
            proc = adapter.spawn(Launch(argv, self.agent.profile_dir,
                                       launch_env, prompt_text,
                                       registered, None if interactive_driver else interactive.delivery_path(
                                           interactive.agent_dir(self.cfg.state_dir, self.agent.name), a.id)), log_path)
        except LaunchProbeDenied as exc:
            self.procs.pop(a.id, None)
            self._api_unspent(a, api_attempt)
            return self._deny_launch(a, intent, pending_wait, exc.reason, before_spawn if reserved else None)
        except LaunchExecError as exc:
            self.procs.pop(a.id, None)
            self._api_unspent(a, api_attempt)
            self.life.to_starting(a, expect=a.state, wait=pending_wait,
                                  pid=0, stamp="", leader_done_at="", **intent["prior"])
            expect = ("starting",)
            # Re-observe after failure so a late permission loss is held until repair.
            if not isinstance(adapter, interactive.InteractiveAdapter):
                observation = launch_readiness.check(adapter.binary, self.agent.profile_dir, env,
                    additional_binaries=(sys.executable,), required_files=(Path(__file__).with_name("spawn_gate.py"),))
            else:
                observation = launch_readiness.check(adapter.python, self.agent.profile_dir, env,
                    additional_binaries=(adapter.base.binary, adapter.tmux), required_files=(interactive.DRIVER,))
            return self._hold_launch_readiness(a, launch_readiness.Observation(
                "exec-denied", f"intended-exec-failed:{exc.errno}", observation.fingerprint), expect)
        except BaseException:
            if a.id not in self.procs:      # no child was registered: the budget reservation goes back
                self._api_unspent(a, api_attempt)
            raise
        previous = self.store.mark(self.agent.name, a.task_id, "launch_readiness_hold")
        if previous and previous[0]:
            self.store.mark(self.agent.name, a.task_id, "launch_readiness_hold", "")
            self.store.event(a.id, "launch_readiness_restored", "intended-exec-succeeded")
        if self._quota_admission_required(a):
            self.store.mark(self.agent.name, a.task_id, "quota_admission_required", "")
        self._last_beat[a.id] = time.monotonic()
        reason = self._record_launch(a, resume, intent["token"])
        # ``delivery`` pairs this start with an unsent end of the same launch (prompt_unsent_reconciled)
        self.emit("resume" if resume else "start", a, title=a.title[:120], session=sid, delivery=intent["token"])
        self._keep_launch_home(a, env)
        self._lane_route[a.id] = lane_route
        if self.observations is not None:
            self._observe_start(a, adapter, interactive.native_tail(argv) if interactive_driver else argv, env)
        if effort_choice is not None:
            self._effort_record(a, effort_choice, log_path,
                                interactive.native_tail(argv) if interactive_driver else argv)
        log.info("%s: %s #%s (%s) pid %s%s", self.agent.name, "resumed" if resume else "started",
                 a.task8, a.title[:60], proc.pid, f" reason={reason}" if reason else "")
        return True

    # ------------------------------------------------------------------ API mode (api_mode.py)
    def _api_cfg(self) -> api_mode.ApiConfig:
        return self.cfg.api or api_mode.ApiConfig()

    def _api_ledger(self) -> api_mode.Ledger:
        cfg = self._api_cfg()
        ledger = getattr(self, "_ledger", None)
        if ledger is None or ledger.path != cfg.ledger:
            ledger = self._ledger = api_mode.Ledger(cfg.ledger or self.cfg.state_dir / "api-spend.sqlite", cfg.pools)
        return ledger

    def _api_route(self, a: Attempt, routed: str):
        """This turn's API route (api_mode.Route), None for the subscription, or False when the start is
        held for a permitted API route that cannot run here (the reason is the attempt's note)."""
        try:
            route = api_mode.select(self.agent, self._api_routed, self._api_cfg())
            if route is None:
                return None
            if (routed != "claude" or self.launch_mode != "headless"
                    or isinstance(self.adapter_for(routed), interactive.InteractiveAdapter)):
                raise api_mode.Refused("api_requires_headless")
            return route
        except api_mode.Refused as exc:
            if exc.fallback:
                # the route is not permitted for this lane: its subscription, as before
                log.info("%s: #%s API route ignored (%s); subscription", self.agent.name, a.task8, exc.reason)
                self.store.event(a.id, "api_route_ignored", exc.reason)
                return None
            log.warning("%s: #%s API turn held: %s", self.agent.name, a.task8, exc.reason)
            self.store.event(a.id, "api_refused", exc.reason)
            self._release_gate(a, "api-held")
            self._release_checkout(a)
            self.life.to_ready(a, pid=0, stamp="", note=f"API turn refused: {exc.reason}")
            self._set_resume_hold(a, time.monotonic() + GATE_HOLD_SECONDS, f"API turn refused: {exc.reason}")
            return False

    def _api_unspent(self, a: Attempt, key: str) -> None:
        """No child ran: the reservation is returned and the same turn may reserve again."""
        if not key:
            return
        try:
            self._api_ledger().release(key)
        except api_mode.Refused as exc:
            log.warning("%s: #%s API reservation not returned: %s", self.agent.name, a.task8, exc.reason)
        self.store.mark(self.agent.name, a.task_id, "api_spend", "")

    def _settle_api(self, a: Attempt, r: TurnResult, base: float | None = None) -> None:
        """An API turn ended: its pool is charged the turn's own cost, ``total_cost_usd`` minus ``base``,
        the session total before this turn (turn_cost: a resumed Claude session reports its running
        total); the whole reservation when the turn reported none. Idempotent: a settled reservation
        stays as it is."""
        got = self.store.mark(self.agent.name, a.task_id, "api_spend")
        try:
            rec = json.loads(got[0]) if got and got[0] else None
        except ValueError:
            rec = None
        if not isinstance(rec, dict) or rec.get("attempt") != a.id or not rec.get("key"):
            return
        cost = r.cost_usd if r.finished else None
        spent = api_mode.turn_spend(cost, base)
        try:
            charged = self._api_ledger().settle(rec["key"], spent, "total_cost_usd_delta")
        except api_mode.Refused as exc:
            log.warning("%s: #%s API spend not settled: %s", self.agent.name, a.task8, exc.reason)
            return                                   # the mark stays: the next settle tries again
        self.store.mark(self.agent.name, a.task_id, "api_spend", "")
        if charged is not None:
            self.store.event(a.id, "api_spend", json.dumps(
                {"key": rec["key"], "charged_usd": api_mode.fmt(charged), "total_cost_usd": cost,
                 "session_base_usd": base, "api_key_source": r.api_key_source}))
            log.info("%s: #%s API turn charged $%s to %s (apiKeySource %s)", self.agent.name, a.task8,
                     api_mode.fmt(charged), ",".join(rec.get("pools") or ()), r.api_key_source or "?")

    def _deny_launch(self, a: Attempt, intent: dict, pending_wait: dict, reason: str, before_spawn=None,
                     hold: bool = True) -> bool:
        """Refuse a native start: same session, pending input retained, one-time reservations returned,
        only a bounded local hold (no WAIT, start_after or park)."""
        undo = getattr(before_spawn, "undo", None)
        if undo is not None:
            undo()
        self._launch_obs.pop(a.task_id, None)           # the next attempt recaptures its candidate
        self.life.to_ready(a, expect=a.state, wait=pending_wait, pid=0, stamp="",
                           leader_done_at="", note="launch observation refused native exec: " + reason,
                           **intent["prior"])
        self.store.event(a.id, "launch_probe_denied", reason)
        self._release_gate(a, "launch-probe-denied")
        self._release_checkout(a)
        if hold:                                        # a pause needs no timer: paused() gates the retry
            self._set_resume_hold(a, time.monotonic() + GATE_HOLD_SECONDS,
                                  "launch observation refused native exec: " + reason)
        return False

    def _auth_hold_attempt(self, a: Attempt, profile: str) -> None:
        """Preserve work, release writer authority and leave a diagnostic local hold."""
        self._release_gate(a, "auth-held")
        self._release_checkout(a)
        note = f"authentication held for profile {profile}"
        self.life.to_ready(a, pid=0, stamp="", note=note)
        self._set_resume_hold(a, time.monotonic() + GATE_HOLD_SECONDS, note)

    def _disk_hold_attempt(self, a: Attempt, seconds: float = GATE_HOLD_SECONDS, reason: str = "") -> None:
        """Return writer authority without changing work, readiness or WAIT context."""
        self._release_gate(a, "disk-held")
        self._release_checkout(a)
        self._set_resume_hold(a, time.monotonic() + seconds, reason or "host capacity held")

    def _record_authentication_failure(self, a: Attempt, auth_only: bool, verification: bool = False) -> str:
        """Record the exact profile that produced the terminal auth failure.

        This is deliberately separate from holding the attempt: the task may
        have left our ownership/status while the child process was running.
        """
        launch = self.store.mark(self.agent.name, a.task_id, "auth_launch")
        try:
            launch = json.loads(launch[0]) if launch and launch[0] else {}
        except ValueError:
            launch = {}
        if not isinstance(launch, dict):
            launch = {}
        profile = launch.get("profile", "")
        account = launch.get("account") if isinstance(launch.get("account"), str) else ""
        if (launch.get("attempt") != a.id or launch.get("turn") != a.turns
                or not isinstance(profile, str) or not auth.PROFILE.fullmatch(profile)):
            # Upgraded while an older runner's process was already running: no
            # evidence of that process's profile. Hold this attempt conservatively;
            # never quarantine a guessed/current account in its place.
            profile = hashlib.sha256(f"unrecorded:{a.id}".encode()).hexdigest()[:32]
            self.store.mark(self.agent.name, a.task_id, "auth_unknown", json.dumps({"attempt": a.id, "profile": profile}))
        auth.hold(self.store, profile, verification=verification, account=account)
        self.store.event(a.id, "auth_failed", str(a.turns))
        if verification:
            self.store.event(a.id, "verification_required", str(a.turns))
        if auth_only:
            self.store.event(a.id, "auth_only_turn", str(a.turns))
        return profile

    def _outage_paused(self) -> bool:
        """Every start waits while several lanes fail on the provider at once."""
        mark = self.store.mark(OUTAGE_OWNER, OUTAGE_TASK, OUTAGE_PAUSE_KEY)
        until = parse_time(mark[0]) if mark and mark[0] else None
        return until is not None and now() < until

    def _provider_outage(self, a: Attempt, task: dict, public_error: str, fleet_pause: bool = True) -> None:
        """A provider outage is neither a failed turn nor a start: back off and retry the same
        attempt, give up only after the outage has lasted ``provider_outage_giveup_minutes``.
        ``fleet_pause=False`` (a host egress failure of one harness) never pauses other lanes' starts."""
        name, tid = self.agent.name, a.task_id
        # not a product turn: the turn budget ignores it, like an authentication-only turn
        self.store.event(a.id, "auth_only_turn", str(a.turns))
        self.store.event(a.id, "provider_outage", str(a.turns))
        if not fleet_pause:
            self.store.event(a.id, "egress_outage", str(a.turns))
        since = self.store.mark(name, tid, "outage_since")
        began = parse_time(since[0]) if since and since[0] else None
        if began is None:
            began = now()
            self.store.mark(name, tid, "outage_since", iso(began))
            self.store.mark(name, tid, "outage_n", "0")
        n = int((self.store.mark(name, tid, "outage_n") or ("0",))[0] or 0) + 1
        self.store.mark(name, tid, "outage_n", str(n))
        lasted = (now() - began).total_seconds() / 60
        limit = self.cfg.provider_outage_giveup_minutes
        if limit and lasted >= limit:
            self.store.mark(name, tid, "outage_since", "")
            log.warning("%s: #%s provider outage lasted %d min", name, a.task8, lasted)
            self._give_up(a, task, f"the provider has failed for {int(lasted)} min: {public_error}")
            return
        delay = min(self.cfg.provider_outage_backoff_cap_seconds,
                    self.cfg.provider_outage_backoff_seconds * 2 ** (n - 1))
        lanes = self.cfg.provider_outage_lanes
        if fleet_pause and lanes and self.store.outage_lanes(now() - dt.timedelta(minutes=15)) >= lanes:
            until = now() + dt.timedelta(seconds=delay)
            mark = self.store.mark(OUTAGE_OWNER, OUTAGE_TASK, OUTAGE_PAUSE_KEY)
            held = parse_time(mark[0]) if mark and mark[0] else None
            if held is None or held <= now():
                log.warning("%s: provider outage on %d+ lanes; starts paused %d s", name, lanes, delay)
            if held is None or until > held:        # a later lane's shorter backoff never shortens the pause
                self.store.mark(OUTAGE_OWNER, OUTAGE_TASK, OUTAGE_PAUSE_KEY, iso(until))
        self.life.to_ready(a, pid=0, stamp="", note="provider outage, retrying")
        self._set_resume_hold(a, time.monotonic() + delay, "provider outage, retrying")
        log.info("%s: #%s provider outage (%d in a row); retry in %d s", name, a.task8, n, delay)

    def _authentication_failed(self, a: Attempt, profile: str, current_route: bool = False) -> None:
        """``current_route``: ``profile`` comes from the environment just built for this spawn,
        so the lane is on the held profile now (not only when an earlier turn launched)."""
        self._auth_hold_attempt(a, profile)
        if self._switch_on_auth(a, profile, current_route):
            self._clear_resume_hold(a.id)  # next turn re-runs every admission/checkpoint gate
            self.store.update(a, note="authentication held; routed to another profile")
            self._signal_auth_hold(a, profile, routed=True)
            return
        if not self._signal_auth_hold(a, profile, routed=False):
            log.info("%s: #%s authentication held; profile %s (operator already told)",
                     self.agent.name, a.task8, profile)

    def _signal_auth_hold(self, a: Attempt, profile: str, routed: bool) -> bool:
        """One operator signal per hold generation and per repeat interval, naming the account:
        a hold met on every admission tick is otherwise only a log line while the lane silently
        spends its fallback account."""
        got = self.store.mark(auth.OWNER, auth.PREFIX + profile, auth.KEY)
        since = got[0] if got and got[0] else ""
        if not since:
            return False
        name = auth.account(self.store, profile) or f"profile {profile}"
        text = (f"[mesh-runner] Login expired: {name}. Lane {self.agent.name} "
                + ("moved to its fallback account and spends it until the login is repaired. "
                   if routed else "is held and does not start work. ")
                + f"Held since {since}. Repair the login, then: mesh-runner clear-auth-hold "
                  f"--config {shlex.quote(self.cfg.config_path or '<runner.toml>')} --profile {profile}")
        return operator_alert.signal(self.store, "auth:" + profile, since, text, self.emit,
                                     incident="auth_hold", lane=self.agent.name,
                                     account=auth.account(self.store, profile), profile=profile,
                                     routed=routed)

    def _harness_binary(self, harness: str) -> str:
        adapter = self.adapter_for(harness)
        return str(getattr(getattr(adapter, "base", adapter), "binary", "") or "")

    def _harness_held(self, a: Attempt, harness: str) -> bool:
        """A launch of a CLI version the provider refuses is not made: same pattern as an
        authentication hold, the attempt keeps its counters and stays ready."""
        held = harness_hold.active(self.store, harness, self._harness_binary(harness))
        if not held:
            return False
        self._release_gate(a, "harness-upgrade-held")
        self._release_checkout(a)
        note = f"{harness} CLI upgrade required; lane held"
        self.life.to_ready(a, pid=0, stamp="", note=note)
        self._set_resume_hold(a, time.monotonic() + GATE_HOLD_SECONDS, note)
        self._signal_harness_hold(harness, held)
        return True

    def _provider_refused(self, a: Attempt, task: dict, category: str) -> None:
        """The provider refused the turn's content (Claude ``stop_reason: refusal``). The same session
        on the same harness is refused again, so it is never resumed there. The card continues in a new session on
        the lane's other harness of the Claude/Codex pair, for this card only and once; without one (or refused
        again after that move) it goes up at once, naming the refusal category. Only the typed category and the
        harness names are written: never the provider's text or the prompt."""
        refused = a.harness
        target = REFUSAL_COUNTERPART.get(refused, "")
        if target not in ([self.agent.harness] + list(self.alt_adapters)):
            target = ""
        moved = self.store.mark(self.agent.name, a.task_id, PROVIDER_REFUSAL_ROUTE)
        if moved and moved[0]:
            target = ""                     # one move per card: a second refusal is no reason to move it back
        self.store.event(a.id, "provider_refusal", json.dumps(
            {"harness": refused, "category": category, "route": target}, sort_keys=True))
        self.emit("provider_refusal", a, harness=refused, category=category, route=target,
                  action="route" if target else "hand_up")
        refusal = f"provider refusal: {category}"
        if target:
            log.info("%s: #%s %s on %s; the card continues on %s", self.agent.name, a.task8, refusal, refused, target)
            # The turn budget ignores the refused turn that moves the card (once per card, so this adds
            # at most one turn): a refusal on the last turn of the budget still gets its one turn there
            # instead of ending as a bare turn cap at the next resume.
            self.store.event(a.id, "auth_only_turn", str(a.turns))
            self.life.to_ready(a, marks={PROVIDER_REFUSAL_ROUTE: target}, pid=0, stamp="",
                               wake_text=prompts.wake_prompt(task, (
                                   f"the provider refused the previous turn on {refused} ({refusal}); the same "
                                   f"session there would be refused again, so this card continues on {target} "
                                   "in a new session")))
            return
        log.info("%s: #%s %s on %s; no other harness for this card: handed up", self.agent.name, a.task8,
                 refusal, refused)
        self._give_up(a, task, f"{refusal} on {refused}: the same session is refused again on this harness and "
                               + ("this card already moved once after a refusal" if moved and moved[0]
                                  else "the lane has no other harness for this card"))

    def _harness_upgrade_required(self, a: Attempt, task: dict, text: str) -> None:
        """The provider refused this CLI version: a fault of the host's binary, not a turn.
        Not a turn without an outcome and not a failed turn: the card's counters stay, the
        turn budget ignores it, the lane is held until the binary changes."""
        self.store.event(a.id, "auth_only_turn", str(a.turns))       # the turn budget ignores it
        self.store.event(a.id, "harness_upgrade_required", str(a.turns))
        held, _ = harness_hold.hold(self.store, a.harness, self._harness_binary(a.harness),
                                    harness_hold.reason(text))
        note = f"{a.harness} CLI upgrade required; lane held"
        self.life.to_ready(a, pid=0, stamp="", note=note)
        self._set_resume_hold(a, time.monotonic() + GATE_HOLD_SECONDS, note)
        log.warning("%s: #%s %s CLI refused by the provider as outdated; lane held",
                    self.agent.name, a.task8, a.harness)
        self._signal_harness_hold(a.harness, held)

    def _signal_harness_hold(self, harness: str, held: dict) -> bool:
        binary = (held.get("binary") or {}).get("path") or self._harness_binary(harness)
        text = (f"[mesh-runner] The provider refuses the installed {harness} CLI as outdated "
                f"({binary}): every lane on it is held, cards keep their place. "
                f"Upgrade the CLI; the hold lifts by itself when the binary changes. "
                f"Provider said: {str(held.get('reason') or '')[:200]}")
        return operator_alert.signal(self.store, "upgrade:" + harness, str(held.get("since") or ""), text,
                                     self.emit, incident="harness_upgrade", harness=harness,
                                     reason=str(held.get("reason") or "")[:300])

    def _start_fingerprint(self, harness: str, task_id: str) -> str:
        """The launch configuration of ``harness`` for this card that a host start hold is about
        (``start_hold.fingerprint``): a start's argv without session or working copies, with the card's
        model/effort marks, the native tail of an interactive wrapper; the same on every lane that
        launches the same flags and model."""
        adapter = self.adapter_for(harness)
        try:
            argv = adapter.start_argv("", Path("/"), [])
            argv = self._with_override_marks(adapter, argv, task_id, harness)
            if isinstance(adapter, interactive.InteractiveAdapter):
                argv = interactive.native_tail(argv)
        except Exception:                       # noqa: BLE001 - an unreadable argv is its own configuration
            argv = []
        return start_hold.fingerprint(harness, argv)

    def _start_refusal_held(self, a: Attempt, harness: str) -> bool:
        """A launch whose configuration the host's start hold covers is not made (``start_hold``): the card
        stays with its executor, ready, with its unsent prompt, and is looked at again after a pause. One
        launch per probe interval goes through; its conversation lifts the hold."""
        if not start_hold.active(self.store, harness):
            return False
        if effort_policy.configured(self.agent.default_effort, self.agent.escalate_effort):
            # the lane policy's effort for this launch is chosen further on and read from a card mark:
            # choose it now, so a launch one level up is a new configuration, not held under the old one
            self._effort_choice(a, self._comments(a.task_id))
        held = start_hold.covers(self.store, harness, self._start_fingerprint(harness, a.task_id))
        if not held:
            return False
        raw, record = start_hold.route(self.store, self.agent.name, harness)
        if (record.get("state") == start_hold.RETURNED and record.get("probe")
                and record.get("since") == held.get("since") and not getattr(self, "_card_routed", False)
                and start_hold.set_route(self.store, self.agent.name, harness, raw,
                                         {**record, "state": start_hold.PROBING, "task": a.task_id, "at": iso()})):
            # the lane came back from its fallback to take the probe (_start_route_back)
            self.store.event(a.id, "start_hold_probe", harness)
            log.info("%s: #%s %s start hold: this launch is the probe of a lane back from its fallback",
                     self.agent.name, a.task8, harness)
            return False
        if start_hold.probe(self.store, harness, held):
            self.store.event(a.id, "start_hold_probe", harness)
            log.info("%s: #%s %s start hold: this launch is the probe", self.agent.name, a.task8, harness)
            return False
        self._release_gate(a, "harness-start-held")
        self._release_checkout(a)
        note = f"{harness} CLI refuses to start on this host; held"
        self.life.to_ready(a, pid=0, stamp="", note=note)
        self._signal_start_hold(harness, held)
        if self._start_route_off(a, harness, held):
            # the next read of the lane's env routes elsewhere: the card goes there now, with its unsent prompt
            self._set_resume_hold(a, time.monotonic(), f"{harness} CLI refuses to start on this host; "
                                                       "the lane's route moved off it")
        else:
            self._set_resume_hold(a, time.monotonic() + start_hold.PAUSE_SECONDS, note)
        return True

    def _signal_start_hold(self, harness: str, held: dict, reasons: list[str] | None = None) -> int:
        """One operator signal per harness and reason of a start hold, with the CLI's words (the masked
        excerpt kept by the hold). ``reasons``: those to signal (default: all of the hold's; a reason
        signalled already is a no-op). Returns how many this caller signalled."""
        sent = 0
        known = held.get("reasons") or {}
        for reason in (known if reasons is None else reasons):
            row = known.get(reason) or {}
            excerpt = str(row.get("excerpt") or "")[:300]
            text = (f"[mesh-runner] The {harness} CLI refuses to start on this host before any conversation "
                    f"(cards: {len(held.get('cards') or [])}+): every launch with that configuration is held, "
                    "cards keep their unsent prompts and their executors. Fix the model or flags in the lane "
                    "config: a changed configuration is not held; otherwise one probe launch every "
                    f"{start_hold.PROBE_MINUTES:g} min lifts it once it starts. CLI said: `{excerpt}`")
            if operator_alert.signal(self.store, f"start:{harness}:{reason}", str(row.get("since") or ""),
                                     text, self.emit, repeat_hours=math.inf, incident="harness_start_hold",
                                     harness=harness, reason=excerpt):
                sent += 1
        return sent

    @property
    def merge_enabled(self) -> bool:
        """``WAIT merge:`` needs the configured gate command and a GitLab to read the merge request from."""
        return bool(self.cfg.merge_command) and self.gitlab is not None

    def _default_baseline(self, out: Outcome) -> Outcome:
        """``until=`` without ``after=``: the baseline is the CI/MR state at the moment the wait is
        declared. A target that is already final (a pipeline in any terminal status, a merge request
        merged or closed), one that cannot be read, or no GitLab leaves the plain wait, which wakes on
        the next check when the result is final; only a non-final target keeps a typed baseline.
        A ``jobs=[...]`` wait never falls back to the plain wait: the pipeline aggregate can stay
        ``manual`` forever, so without a baseline it is sent back instead."""
        plain = dataclasses.replace(out, extra={})
        jobs = (out.extra.get("ci_default") or {}).get("jobs")
        if self.gitlab is None:
            return self._jobs_baseline_refused(out, "no GitLab is configured") if jobs else plain
        try:
            if out.extra.get("mr_default"):
                row = self.gitlab.get_mr(out.target)
                sha = row.get("sha") if isinstance(row, dict) else None
                if (isinstance(row, dict) and row.get("state") == "opened" and isinstance(sha, str)
                        and re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", sha)):
                    return dataclasses.replace(out, extra={
                        "mr_state": {"predicate": "merged", "sha": sha, "state": "opened"}})
                return plain
            predicate = out.extra["ci_default"]["predicate"]
            row = self.gitlab.get_mr(out.target) if out.kind == "mr" else self.gitlab.get_pipeline(out.target)
            if out.kind == "mr" and (not isinstance(row, dict) or row.get("state") != "opened"):
                if jobs:
                    return self._jobs_baseline_refused(out, "its merge request is not open")
                return plain                    # merged, closed or in transit: nothing a baseline could wait for
            sha, pid, status = ci_observation(self.gitlab, out.kind, out.target, row=row)
        except Exception as e:                  # noqa: BLE001 - unreadable: the plain wait stands
            log.info("%s: default CI baseline for %s unreadable: %r", self.agent.name, out.target, e)
            return self._jobs_baseline_refused(out, "its pipeline could not be read") if jobs else plain
        if jobs:
            # read from the named jobs: a final pipeline status (manual) says nothing about them
            return dataclasses.replace(out, extra={"ci_change": {
                "predicate": predicate, "sha": sha, "pipeline": pid, "status": status, "jobs": jobs}})
        if status in PIPELINE_DONE:
            return plain                        # already final: the plain wait wakes on the next check
        return dataclasses.replace(out, extra={"ci_change": {
            "predicate": predicate, "sha": sha, "pipeline": pid, "status": status}})

    @staticmethod
    def _jobs_baseline_refused(out: Outcome, why: str) -> Outcome:
        return Outcome("unparsed", line=out.line, note=(
            f"`jobs=[...]` wait on {out.target} sent back: {why}, so there is no baseline to read the "
            "named jobs from; declare it again, or with an explicit `after=<sha>:<pipeline-id>:<status>`"))

    def _read_outcome(self, a: Attempt, result: TurnResult, comments: list[dict]) -> OutcomeRead:
        """How the turn ended: the typed outcome the agent recorded through Mesh's turn commands in this
        turn. Mesh has validated it and already holds its wait (and released the checkout). Text is not
        read: a ``⏳ WAIT`` / ``↻ NEXT`` line in a comment or in the final message is prose, and a turn
        without a typed outcome has none. The read costs one Mesh read per settled turn (two when the
        outcome is a wait: the row names only the wait's id). When Mesh cannot be read the result is
        ``deferred``: the turn is not settled as "no outcome"."""
        started = turn_start = parse_time(a.turn_started_at)
        window = self._no_outcome_window(a)
        widened = window is not None and (started is None or window < started)
        if widened:
            # The correction of a turn settled as "no outcome": a command the session recorded after
            # that settle and before this turn's anchor is read too (it may be all there is, when every
            # command of this turn was refused on the lease Mesh had already released).
            started = window
        typed = self._typed_outcome(a, started)
        if typed is TYPED_UNREADABLE:
            return OutcomeRead(None, "", deferred=True)
        if typed is not None:
            outcome, at = typed
            recorded = parse_time(at)
            if widened and turn_start is not None and recorded is not None and recorded <= turn_start:
                self.store.event(a.id, "late_typed_outcome",
                                 f"{str((outcome.typed or {}).get('kind') or '')}:{outcome.kind}"[:200])
            return OutcomeRead(outcome, at, "typed")
        return OutcomeRead(None, self._anchor(comments))

    def _typed_outcome(self, a: Attempt, started: dt.datetime | None):
        """(Outcome, its created_at) of the newest turn outcome this agent recorded through Mesh's turn
        commands after this turn started; None when there is none; ``TYPED_UNREADABLE`` when Mesh could
        not be read. A Mesh without the turn-outcomes read (404) has none.

        A wait outcome is stood on only while its wait is still the agent's active one: a wait met,
        superseded or cancelled since is an ``unparsed`` outcome that says so, never a silent "nothing"."""
        try:
            rows = self.mesh.turn_outcomes(a.task_id)
        except MeshError as e:
            if e.status in (404, 405, 501):
                return None
            return TYPED_UNREADABLE
        except OSError:
            return TYPED_UNREADABLE
        for row in rows:
            at = parse_time(row.get("created_at"))
            if at is None or (started is not None and at <= started):
                break                                    # newest first: the rest predate this turn
            if row.get("agent_id") != self.agent_id:
                continue
            wait = None
            if row.get("kind") == "wait":
                try:
                    if row.get("wait_server_observed") is True and row.get("wait_id"):
                        # The target may finish before the agent process exits.
                        # Read this exact receipt even when it is already resolved.
                        wait = self.mesh.wait_receipt(a.task_id, row["wait_id"])
                    else:
                        wait = self.mesh.active_wait(a.task_id, self.agent_id)
                except (MeshError, OSError):
                    return TYPED_UNREADABLE
                if not wait or (row.get("wait_id") and wait.get("id") != row.get("wait_id")):
                    outcome = typed_unparsed(row, None, "its wait is no longer the active one on this card "
                                                        "(met, superseded or cancelled since)")
                    self.store.event(a.id, "typed_outcome", f"{row.get('kind')}:{row.get('id') or ''}")
                    return outcome, row.get("created_at") or ""
            outcome = from_typed(row, wait, now(), a.task8, merge=self.merge_enabled)
            if outcome.extra.get("ci_default") or outcome.extra.get("mr_default"):
                outcome = self._default_baseline(outcome)
            self.store.event(a.id, "typed_outcome", f"{row.get('kind')}:{row.get('id') or ''}")
            return outcome, row.get("created_at") or ""
        return None

    def _turn_over(self, a: Attempt) -> bool:
        """True when the turn's whole process group is gone. Enforces the turn
        time limit and the grace for children left behind by the leader."""
        proc = self.procs.get(a.id)
        if proc is not None:
            proc.poll()                         # reap our child so its pid can disappear
        if not group_alive(a.pid, a.stamp):
            return True
        leader_alive = (proc.returncode is None) if proc is not None else bool(proc_stamp(a.pid))
        current = now()
        if not leader_alive:
            if not a.leader_done_at:
                self.store.update(a, leader_done_at=iso())
                return False
            done_at = parse_time(a.leader_done_at)
            if done_at and current - done_at > dt.timedelta(minutes=self.cfg.straggler_grace_minutes):
                self.store.event(a.id, "kill", "children outlived the agent's turn")
                self._kill(a)
            return False
        turn_start = parse_time(self._turn_wall_start(a))
        if turn_start and current - turn_start > dt.timedelta(minutes=self.cfg.max_turn_minutes):
            self.store.event(a.id, "kill", f"turn exceeded {self.cfg.max_turn_minutes} min")
            self._kill(a)
        elif turn_start:
            self._watch_progress(a, turn_start.timestamp())
        return False

    def _progress_signal(self, a: Attempt, started: float) -> watchdog.Signal | None:
        """Where the running turn stands. An interactive turn's log stays empty until it ends, so
        its driver reports in a progress file; a headless turn is judged by its log."""
        key = Path(a.log_path).name.split(".")[0] if a.log_path else a.id
        report = interactive.read_progress(interactive.agent_dir(self.cfg.state_dir, self.agent.name), key)
        if report and int(report.get("pid") or 0) == a.pid:           # not an earlier turn's file
            return watchdog.Signal("driver", str(report.get("phase") or "launcher"),
                                   float(report.get("progress_at") or started), bool(report.get("external_wait")),
                                   float(report.get("updated") or 0), bool(report.get("held")),
                                   float(report.get("released_at") or 0))
        if isinstance(self.adapter_for(a.harness), interactive.InteractiveAdapter):
            if started < self._boot:
                return None                  # a driver of an older runner reports nothing: cannot be judged
            return watchdog.Signal("driver", "launcher", started)
        try:
            st = Path(a.log_path).stat()
        except OSError:
            return None
        # A headless log is a progress clock only (first output is not judged from it).
        return watchdog.Signal("log", "log", st.st_mtime if st.st_size else started)

    def _watch_progress(self, a: Attempt, started: float) -> None:
        """End a turn that shows no first output / no progress beyond the configured limits.
        The turn is cut off like one past max_turn_minutes: the card's checkout, the worktree
        and everything saved in it stay; the next tick settles it and the usual paths resume
        or hand the task on."""
        cfg = self.cfg
        if not (cfg.turn_first_output_minutes > 0 or cfg.turn_idle_minutes > 0 or cfg.turn_external_wait_minutes > 0):
            return
        if (a.id, a.turns) in self._watchdog_fired or self._watchdog_recorded(a):
            return
        reason = watchdog.judge(self._progress_signal(a, started), started=started, now=time.time(),
                                first_output_minutes=cfg.turn_first_output_minutes,
                                idle_minutes=cfg.turn_idle_minutes,
                                external_wait_minutes=cfg.turn_external_wait_minutes)
        if not reason:
            return
        self._watchdog_fired.add((a.id, a.turns))
        log.warning("%s: #%s turn watchdog: %s", self.agent.name, a.task8, reason)
        self.store.event(a.id, "watchdog", reason)
        self.store.event(a.id, "kill", f"turn watchdog: {reason}")
        self._kill(a)                        # the driver first: no process may type into the session after this
        if isinstance(self.adapter_for(a.harness), interactive.InteractiveAdapter):
            self._close_window(a)

    def _watchdog_recorded(self, a: Attempt) -> bool:
        """A watchdog event already stored for the current turn (since its last `running`
        state): the in-memory set does not survive a runner restart, the store does."""
        for _, kind, detail in reversed(self.store.events(a.id)):
            if kind == "state" and detail == "running":
                return False
            if kind == "watchdog":
                self._watchdog_fired.add((a.id, a.turns))
                return True
        return False

    def _close_window(self, a: Attempt) -> None:
        """Close the attempt's harness window so a stuck session cannot write beside the one
        the next turn resumes (it resumes by session id in a fresh window). Only called after
        the turn's driver is gone."""
        if group_alive(a.pid, a.stamp):
            return                           # the driver outlived the kill: leave the window to it
        key = Path(a.log_path).name.split(".")[0] if a.log_path else a.id
        self._tmux.kill_window(interactive.session_name(self.agent.name), key)
        interactive.forget(interactive.agent_dir(self.cfg.state_dir, self.agent.name), key)

    def _turn_wall_start(self, a: Attempt) -> str:
        for at, kind, detail in reversed(self.store.events(a.id)):
            if kind == "state" and detail == "running":
                return at
        return ""

    def _kill(self, a: Attempt) -> None:
        proc = self.procs.get(a.id)

        def alive() -> bool:
            if proc is not None:
                proc.poll()            # reap our child, or its zombie keeps the group "alive"
            return group_alive(a.pid, a.stamp)

        # A live child of ours holds its pid (even as a zombie until reaped); once it is gone
        # or reaped, the pid can belong to a different process.
        ours_alive = proc is not None and proc.poll() is None
        if not ours_alive and pid_reused(a.pid, a.stamp):
            # The pid now belongs to a different process: the attempt's group is gone, and
            # signalling would hit an unrelated group.
            log.warning("attempt %s: pid %s was reused (stamp %r differs); not signalling",
                        a.id, a.pid, a.stamp)
            return
        interrupt_group(a.pid, signal.SIGTERM)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline and alive():
            time.sleep(0.2)
        if alive():
            interrupt_group(a.pid, signal.SIGKILL)
            time.sleep(0.2)
            alive()

    def settle(self, a: Attempt) -> None:
        """A turn finished: decide what happens to the attempt. A fenced write of the Runner refused for a
        lost lock while it settles ends the attempt and stops here (``LockLost``)."""
        self._settling = a.id
        try:
            self._settle(a)
        finally:
            self._settling = None

    def _settle(self, a: Attempt) -> None:
        if (a.id, a.turns) in self._gate_returned:
            self._gate_returned.discard((a.id, a.turns))   # given back when the turn's end was seen
        else:
            self._release_gate(a, "turn-end")
        result = (self.adapter_for(a.harness).parse_turn(Path(a.log_path), self._obs_home.get(a.id) or {},
                                                       self._turn_wall_start(a)) if a.log_path else TurnResult())
        stderr = ""
        if a.log_path:
            try:
                stderr = Path(a.log_path).with_suffix(".stderr").read_text(errors="replace")[-4000:]
            except OSError:
                pass
        if result.session_id and result.session_id != a.session_id:
            self.store.update(a, session_id=result.session_id)
        self._note_context_overheat(a, result)
        base = self._report_spend(a, result)
        self._settle_api(a, result, base)
        self._record_rate_limit(a, result)
        try:
            observed = self._observed_turn(a, result)
        except Exception as e:                    # an unreadable rollout never fails a settle
            log.debug("%s: observed turn unreadable: %s", self.agent.name, type(e).__name__)
            observed = None                       # each consumer retries and skips on its own
        self._sync_profile_runtime(a, result, observed)
        if self.observations is not None:
            self._observe_settle(a, result, observed)
        self.procs.pop(a.id, None)
        lost = self._lock_loss_stop(a)
        if lost is not None:
            # stopped for a lost lock: no outcome is read and nothing is written on the card
            self._finish(a, "failed", f"checkout lost: {lost}", lock_lost=True)
            return
        if a.mode == source_review.MODE:
            source_review.settle(self, a, result)
            return
        task = self._task(a.task_id)
        if self._still_ours(task, a.mode) and not self._settle_native(a, task):
            return
        auth_profile = None
        if a.harness in AUTH_HARNESSES and (result.auth_failed or result.verification_required):
            # The process's exact profile is evidence even if ownership/status
            # changed before settle. Record it before releasing this attempt.
            auth_profile = self._record_authentication_failure(a, result.auth_only, result.verification_required)
        if not self._still_ours(task, a.mode):
            if auth_profile is None and self._handed_back(task):
                self._keep_handback_wait(a, result)
            done = bool(task) and self.cats.category(task) in ("done", "review", "cancelled")
            if auth_profile is None:
                self._note_ownership_loss(a, task)
            # A terminal auth failure is operational evidence, not completion
            # evidence for this task; do not write a completion comment onto a
            # card that has moved to another owner/status.
            self._end_limit_streak(a)
            self._finish(a, "completed", "task left the agent's working statuses",
                         report=done and auth_profile is None)
            return
        if auth_profile is not None:
            self._end_limit_streak(a)                  # not a limit: a later one starts a new streak
            self._authentication_failed(a, auth_profile)
            return
        stream_never_began = (not result.finished and not result.is_error and not result.final_text
                              and not result.session_id and bool(stderr.strip()))
        outage_turn = (result.provider_status in ("rate_limit", "unavailable", "session_missing")
            or (result.is_error or stream_never_began) and bool(PROVIDER_OUTAGE_HINT.search(
            f"{result.error_details or result.error} {result.final_text} {stderr[-500:]}"))
            or result.upgrade_required
            or (result.is_error and bool(EGRESS_HINT.search(result.error_details or result.error))))
        capped = (a.turns - self.store.auth_turns(a.id) >= self.cfg.max_turns and not outage_turn
                  and not self._cap_at_resume(a))
        if capped and result.provider_refusal:
            # the capped turn was the provider's refusal of its content: it moves (or goes up) naming that
            # refusal, never as a bare turn cap that loses the category and the lane's other harness
            self._provider_refused(a, task, result.provider_refusal)
            return
        if capped:
            self._give_up(a, task, f"stopped after {a.turns} turns on this task")
            return
        no_session = NO_SESSION_HINT.search(f"{stderr} {result.error_details or result.error}")
        unsupported = a.turns > 1 and UNSUPPORTED_RESUME_HINT.search(
            f"{stderr} {result.error_details or result.error}") and (not result.finished or result.is_error)
        restarted = self.store.mark(self.agent.name, a.task_id, "session_restart")
        if unsupported and restarted and restarted[0] == a.id:
            # the fresh session was refused the same way: no more unchanged resumes, checkpoint and lease stay
            self._give_up(a, task, "the harness cannot resume this thread (child of another session); "
                                   "restarting it once did not help")
            return
        no_session = no_session or unsupported
        if (a.turns > 1 and no_session and (not result.finished or result.is_error)
                and not (restarted and restarted[0] == a.id)):
            # resumed a session the harness does not know (it may report that as an error
            # result, not only on stderr): start the task over, same worktrees; once per
            # attempt, so an error text that merely looks like this cannot loop
            self.store.mark(self.agent.name, a.task_id, "session_restart", a.id)
            self.store.event(a.id, "session_restart", "resume_unsupported" if unsupported else "session_missing")
            self.life.to_ready(a, session_id="", wake_text="")
            return
        if (not result.finished and not result.is_error and not result.final_text
                and not result.session_id and stderr.strip()):          # the stream never began
            # the harness died before its stream began (bad flag, untrusted dir, missing
            # binary): a harness error with its own words, not a silent "no outcome"
            result.is_error, result.error = True, stderr.strip()[-300:]
        if not result.is_error and (self.store.mark(self.agent.name, a.task_id, "outage_since") or ("",))[0]:
            self.store.mark(self.agent.name, a.task_id, "outage_since", "")   # the provider answered: the outage is over
        if not result.is_error:
            self._end_limit_streak(a)                  # the provider answered: the limit streak ends
        if result.is_error and result.upgrade_required:
            self._harness_upgrade_required(a, task, result.error_details or result.error)
            return
        if result.is_error and result.provider_refusal:
            # the provider's typed refusal of this content: not a transient harness error to resume
            self._provider_refused(a, task, result.provider_refusal)
            return
        if result.is_error:
            if result.provider_status == "rate_limit":
                delay = max(GATE_HOLD_SECONDS, result.retry_after_seconds or 0)
                self.store.event(a.id, "auth_only_turn", str(a.turns))
                self.life.to_ready(a, pid=0, stamp="", note=result.error)
                self._set_resume_hold(a, time.monotonic() + delay, result.error)
                return
            if result.provider_status == "unavailable":
                self._provider_outage(a, task, result.error, fleet_pause=False)
                return
            text = (result.error if a.harness in neurohub.PROVIDERS else
                    f"{result.error_details or result.error} {result.final_text} {stderr[-500:]}")
            public_error = public_harness_error(text)
            if EGRESS_HINT.search(result.error_details or result.error):
                # the adapter's typed verdict only: not a quota, not a login, not a fault of the task
                self._provider_outage(a, task, public_error, fleet_pause=False)
                return
            if PROVIDER_OUTAGE_HINT.search(text):
                self._provider_outage(a, task, public_error)
                return
            if self.store.mark(self.agent.name, a.task_id, "outage_since"):
                self.store.mark(self.agent.name, a.task_id, "outage_since", "")
            if QUOTA_HINT.search(text) or result.rate_limit_rejected:
                # The terminal error requires fresh account admission, not a card
                # schedule or a pause of unrelated work on this lane. The gate
                # checks the existing catalog policy, including allowed reserves.
                # A headless turn carries the provider's typed verdict (rate_limit_event
                # "rejected"): the account limit is read from it, not from the wording.
                self.store.mark(self.agent.name, a.task_id, "quota_admission_required", a.id)
                limit = result.rate_limit if result.rate_limit_rejected else None
                # the limit's own words only: the model's final text and stderr may name any time
                switched = self._route_limit(a, limit, lambda: result.error_details or result.error)
                self.life.to_ready(a, pid=0, stamp="",
                    wake_text=prompts.wake_prompt(task,
                        "the provider limit was hit; account routing selected another account"
                        if switched else "the provider limit was hit; fresh account capacity admission is required"))
                return
            self._end_limit_streak(a)                  # another failure: not a limit in a row
            failures = a.no_outcome + 1
            startup = not result.session_id        # the harness reported none (Claude's pre-assigned a.session_id does not count)
            if startup:
                public_error += f" — startup: `{startup_error_excerpt(text)}`"
            if startup and failures >= self.cfg.max_startup_failures:
                # no session ever began: every retry dies the same way, so stop early and say why
                self._give_up(a, task, f"the harness did not start a session in {failures} turns: {public_error}")
            elif POLICY_REFUSAL_HINT.search(text):
                # the provider refuses this content; the same prompt on the same harness is
                # refused again, so hand the task up now instead of spending max_failures turns
                self._give_up(a, task, f"the harness refused the content: {public_error}")
            elif failures > self.cfg.max_failures:
                self._give_up(a, task, f"stopped after {failures} failed turns: {public_error}")
            else:
                self.life.to_ready(a, no_outcome=failures,
                                   wake_text=prompts.wake_prompt(task, f"the previous turn failed: {public_error}"))
            return
        if result.compactions and self._over_compaction_cap(a, task, result.compactions):
            return
        comments = self._comments(a.task_id)
        read = self._read_outcome(a, result, comments)
        if read.deferred:
            self._defer_outcome_read(a)
            return
        self._close_no_outcome_window(a)          # read: this settle stands on what the window held
        self._settle_outcome(a, task, result, comments, read)

    def _settle_outcome(self, a: Attempt, task: dict, result: TurnResult, comments: list[dict],
                        read: OutcomeRead, late: bool = False) -> None:
        """Act on the outcome read for the turn: also (``late``) for a command recorded after its turn
        was settled as "no outcome" (``_late_outcome``), where ``result`` is empty."""
        outcome, at = read.outcome, read.at
        late_at = (at or iso()) if late else ""
        self._forget_lease_mesh_released(a, outcome)
        if outcome is not None and outcome.kind == "time":
            # Settlement is the admission boundary. A typed time wait was built from Mesh's own fields
            # (outcome.from_typed checks them); its line is only a rendering and is not parsed back.
            if quota_time_wait({"kind": "time", "line": outcome.line, **outcome.extra}):
                outcome = Outcome("unparsed", note=QUOTA_TIME_WAIT_GUIDANCE, line=outcome.line)
            elif a.mode == "work" and (refusal := self._open_mr_time_wait(task)):
                # A timer standing in for the card's own MR/CI event. Refused like any time wait this runner
                # cannot act on: corrected once in the same session, held for a correction when repeated
                # (``_no_outcome``; the typed provenance keeps wait_kind "time" for that).
                self.store.event(a.id, "open_mr_time_wait_refused", refusal.splitlines()[1][:200])
                outcome = dataclasses.replace(outcome, kind="unparsed", until=None, extra={}, note=refusal)
        self._count_outcome(a, read, outcome)
        # Mesh already asked: the agent through a decision request (`ask_agent`), or the person through
        # the `❓ Blocking` comment and the human gate it armed (`ask_human`). The runner posts nothing,
        # converts nothing and routes nothing. A question to an agent still gets its request card from
        # effects.on_wait: Mesh records the request and delivers it to nobody.
        mesh_ask = outcome is not None and (
            (outcome.kind == "decision" and bool(outcome.typed.get("decision_request_id")))
            or (outcome.kind == "blocking" and bool(outcome.typed.get("human_gate_ref"))))
        if outcome is not None and outcome.note == QUOTA_TIME_WAIT_GUIDANCE:
            self._reject_quota_time_wait(a, task)
            return
        if ((outcome is None or outcome.kind in ("unparsed", "next"))
                and (label := self._park_label(task))):
            # park:* is the turn's outcome in work and review; NEXT must not bypass the label
            self._park(a, task, label, "turn end")
            return
        if ((outcome is None or outcome.kind in ("unparsed", "next"))
                and (held := self._schedule_hold_reason(a, task))):
            # someone's future start_after holds the card as the start path does: no correction, no NEXT
            self._schedule_hold(a, task, held, "turn end")
            return
        if (outcome is None or outcome.kind == "unparsed") and result.upgrade_required:
            # the turn ended on the provider's refusal of this CLI version: no outcome was
            # possible, so this is a held lane, not a miss of the card
            self._harness_upgrade_required(a, task, result.error_details or result.error)
            return
        if (outcome is None or outcome.kind == "unparsed") and result.provider_refusal:
            # the turn ended on the provider's refusal of its content without a turn command: resuming
            # the same session is refused again, so this is no miss of the card to send back
            self._provider_refused(a, task, result.provider_refusal)
            return
        if self._own_review_resent(a, outcome, comments):
            # The author sent its own card, already in review and still assigned to it,
            # to review again (finish_task to=review). Mesh moved nothing, so the turn used to be
            # refused as unsettled and the author asked its lead for a route. The card is where
            # it should be: the review router assigns the reviewer; the attempt ends here.
            self._finish(a, "completed", OWN_REVIEW_RESENT)
            return
        if outcome is None and (changed := [r for r in self._fence_refusals(a)
                                            if r.code == checkout_fence.REVISION_CHANGED]):
            # Mesh refused the turn's closing write because the task changed under it: the agent was
            # told to read it again. Not a turn without an outcome; the next turn starts from the new text.
            self.store.event(a.id, "input_revision_changed", str(changed[-1].input_revision))
            self.life.to_ready(a, no_outcome=0, wake_text=prompts.wake_prompt(
                task, "the task's title, description or custom fields changed while the previous turn ran, "
                      "so Mesh refused its closing write (input_revision_changed). Read the task again "
                      "(get_task) and then end the turn with one Mesh turn command."))
            return
        if outcome is None or outcome.kind == "unparsed":
            self._no_outcome(a, task, outcome, late=late_at, seen=at)
            return
        self.store.event(a.id, "readable_outcome", outcome.kind)   # the kind: NEXT is no verdict
        end_digest = self._work_digest(a) if self.cfg.loop_streak_limit > 0 else None
        sent_back = lambda: self._loop_guard(a, task, outcome, comments, end_digest, bounced=True)
        queue_contract = None
        if a.mode == "work" and outcome.kind in ("time", "queue"):
            try:
                queue_contract = self._queue_source(task, time.time())
                if queue_contract and outcome.kind == "queue":
                    # After a served ANY wake only the targets it did not cover remain.
                    queue_contract = queue_wait.effective(self.store, a, self.agent_id, queue_contract)
                elif queue_contract and queue_wait.served(self.store, a, self.agent_id, queue_contract):
                    queue_contract = None
            except MeshError:
                return  # retry settlement, without another turn or a stale source
        if outcome.kind == "queue" and (queue_contract is None or outcome.target != a.task8):
            # No typed source, an already served one, or another card's id: nothing to observe.
            self._no_outcome(a, task, Outcome("unparsed", line=outcome.line, note=QUEUE_WAIT_GUIDANCE), late=late_at, seen=at)
            return
        native_receiver = None
        if outcome.kind == "native":
            try:
                with native_result_config.paths(self.cfg) as native:
                    if native.journal is None:
                        raise native_result_wait.Refused("native_result_dir is not configured")
                    native_receiver = native_result_wait.arm(
                        native_result_wait.Ledger(native.journal), outcome.target,
                        dataclasses.asdict(a), self._task(a.task_id), self.agent_id)
            except (native_result_wait.Refused, OSError) as exc:
                # Invalid registration is not a supported wait or a retry timer.
                # Preserve the declaration and explicit owner/grounds for repair.
                blocked = {"owner": self.agent_id, "reason": str(exc)[:512]}
                if not self.life.to_unknown(a, marks={}, expect=a.state, expect_wait=a.wait,
                    pid=0, stamp="", note="native WAIT registration refused",
                    wait={"kind": "native", "target": outcome.target,
                          "native_delivery_failed": blocked}):
                    return
                self.emit("native_registration_refused", a, **blocked)
                self._comment(a.task_id, "[runner] Native WAIT registration refused; owner="
                    + self.agent_id + ". Reason: " + blocked["reason"]
                    + ". Explicit integration repair required; no automatic replay.", key=f"native-registration-held|{a.id}|{a.turns}")
                self._release_gate(a, "native-registration-held")
                self._release_checkout(a)
                return
        receipt_reg = None
        if outcome.kind == "receipt":
            receipt_reg = self._receipt_registration(a, outcome)
            if receipt_reg is None:
                self._no_outcome(a, task, Outcome("unparsed", line=outcome.line, note=receipt_wait.WAIT_GUIDANCE), late=late_at, seen=at)
                return
        gmail_reg = None
        if outcome.kind == "gmail":
            gmail_reg = self._gmail_registration(a, outcome)
            if gmail_reg is None:
                self._no_outcome(a, task, Outcome("unparsed", line=outcome.line, note=gmail_watch.WAIT_GUIDANCE), late=late_at, seen=at)
                return
        recovery_reg = None
        if outcome.kind == "recovery":
            recovery_reg = self._recovery_registration(a, outcome)
            if recovery_reg is None:
                self._no_outcome(a, task, Outcome("unparsed", line=outcome.line, note=recovery_wait.WAIT_GUIDANCE), late=late_at, seen=at)
                return
        stall_reg = None
        if outcome.kind == "stall":
            stall_reg = self._stall_registration(a, outcome)
            if stall_reg is None:
                self._no_outcome(a, task, Outcome("unparsed", line=outcome.line, note=stall_wait.WAIT_GUIDANCE), late=late_at, seen=at)
                return
        if outcome.kind == "manual" and not self._manual_wait_allowed(a, task, outcome):
            self._no_outcome(a, task, Outcome("unparsed", line=outcome.line, note=MANUAL_WAIT_GUIDANCE), late=late_at, seen=at)
            return
        lifecycle_reg = None
        if outcome.kind == "lifecycle":
            lifecycle_reg = self._lifecycle_registration(a, outcome)
            if lifecycle_reg is None:
                self._no_outcome(a, task, Outcome("unparsed", line=outcome.line, note=lifecycle_wait.WAIT_GUIDANCE), late=late_at, seen=at)
                return
        outcome = self._bind_ci_attempt(outcome, at)
        missing = self._missing_pipeline_wait(a, outcome)
        if missing:
            if sent_back():
                return
            # a wait that can never be observed: same budget as the other sent-back waits
            self.store.outcome(a, "wait")
            if self._over_budget(a, task):
                return
            self.life.to_ready(a, no_outcome=0, wake_text=prompts.wake_prompt(task, missing))
            log.info("%s: #%s wait on %s sent back: the pipeline does not exist on its host",
                     self.agent.name, a.task8, outcome.target)
            return
        jobs_problem = self._jobs_wait_problem(a, outcome)
        if jobs_problem:
            if sent_back():
                return
            # a wait on named jobs that cannot wake: same budget as the other sent-back waits
            self.store.outcome(a, "wait")
            if self._over_budget(a, task):
                return
            self.life.to_ready(a, no_outcome=0, wake_text=prompts.wake_prompt(task, jobs_problem))
            log.info("%s: #%s wait on jobs of %s sent back", self.agent.name, a.task8, outcome.target)
            return
        dead, dead_again = self._canceled_pipeline_wait(a, outcome)
        if dead:
            if sent_back():
                return
            # Same budget as the other sent-back waits: a session that keeps re-declaring it
            # still reaches the wait budget.
            self.store.outcome(a, "wait")
            if self._over_budget(a, task):
                return
            self.life.to_ready(a, no_outcome=0, wake_text=prompts.wake_prompt(task, dead))
            log.info("%s: #%s wait on %s sent back: the pipeline is in a terminal canceled state",
                     self.agent.name, a.task8, outcome.target)
            return
        stale = (self._stale_ci_baseline(a, {"kind": outcome.kind, "target": outcome.target,
                                             "ci_change": outcome.extra["ci_change"]})
                 if not dead_again and outcome.kind in ("pipeline", "mr") and outcome.extra.get("ci_change") else "")
        if stale:
            if sent_back():
                return
            # This wait cannot wake when its after=...:running baseline was already delivered as
            # failed. Send it back, but count it as an
            # idle wait: a session that keeps re-declaring it still reaches the wait budget.
            self.store.outcome(a, "wait")
            if self._over_budget(a, task):
                return
            self.life.to_ready(a, no_outcome=0, wake_text=prompts.wake_prompt(task, stale))
            log.info("%s: #%s CI wait with a stale baseline sent back", self.agent.name, a.task8)
            return
        unattended = "" if dead_again else self._unattended_ci_wait(a, outcome)
        if unattended:
            if sent_back():
                return
            # Nobody will make this happen: a blocked manual stage, a finished red pipeline, or
            # the task's own MR that no review has passed. Same budget as the stale-baseline
            # bounce: a session that keeps re-declaring it still reaches the wait budget.
            self.store.outcome(a, "wait")
            if self._over_budget(a, task):
                return
            self.life.to_ready(a, no_outcome=0, wake_text=prompts.wake_prompt(task, unattended))
            log.info("%s: #%s %s wait on %s sent back: it cannot complete on its own",
                     self.agent.name, a.task8, outcome.kind, outcome.target)
            return
        idle_card = "" if outcome.typed.get("server_observed") is True else self._card_wait_told(a, outcome)
        if idle_card:
            # never armed, so no wake ends it: the next outcome would only supersede the Mesh wait and
            # leave its blocks edge holding the card on a gate it never declared
            self._drop_sent_back_card_wait(a, outcome, idle_card)
            if sent_back():
                return
            # same budget as the stale-baseline bounce: a session that keeps re-declaring it
            # still reaches the wait budget
            self.store.outcome(a, "wait")
            if self._over_budget(a, task):
                return
            self.life.to_ready(a, no_outcome=0, wake_text=prompts.wake_prompt(task, idle_card))
            log.info("%s: #%s card wait on #%s sent back: %s", self.agent.name, a.task8, outcome.target,
                     # cut at the sentence end, not the first ';': the human-gate kind carries its own
                     # ("human gate; decision → @lead") and the log would lose the addressee
                     idle_card.partition("; a release gate")[0].removeprefix(f"#{outcome.target} itself "))
            return
        undeployable = "" if outcome.typed.get("server_observed") is True else self._deployed_wait_told(a, outcome)
        if undeployable:
            self._drop_sent_back_card_wait(a, outcome, undeployable)
            if sent_back():
                return
            # same budget as the other bounces: a session that keeps re-declaring it reaches the budget
            self.store.outcome(a, "wait")
            if self._over_budget(a, task):
                return
            self.life.to_ready(a, no_outcome=0, wake_text=prompts.wake_prompt(task, undeployable))
            log.info("%s: #%s card wait on #%s until=deployed sent back: %s", self.agent.name, a.task8,
                     outcome.target, undeployable.partition(". No deploy")[0].removeprefix(f"#{outcome.target} "))
            return
        # the wait is accepted from here on: only now may it retire a delivery receipt
        self._forget_spent_ci_delivery(a, outcome)
        if self._loop_guard(a, task, outcome, comments, end_digest):
            return
        recheck = self.store.mark(self.agent.name, a.task_id, "recheck_wake")
        owner, _, count = str(recheck[0] if recheck else "").rpartition(":")
        # a mark left by another attempt (one that ended without an outcome) is not this turn's
        rechecks = int(count) if owner == a.id and count.isdigit() else 0
        if recheck and recheck[0]:
            self.store.mark(self.agent.name, a.task_id, "recheck_wake", "")
        # a wait (or a Blocking ask) declared again after a re-check is recorded as "recheck":
        # the budget does not count it
        # ...and so is the very same wait declared again after any wake (a comment that
        # changed nothing): re-declaring a standing condition is not new work
        met = self.store.mark(self.agent.name, a.task_id, "met_wake")
        progressed = bool(met and met[0] == a.id)
        # ...and a wait declared after the previous one was met (a pipeline finished, a card
        # closed, an answer came) is a step of the work, recorded as "step": the wait budget
        # is for a session that keeps waking and waiting with nothing moving
        prev_wait = a.wait or {}
        same = (outcome.kind != "next" and prev_wait.get("kind") == outcome.kind
                and prev_wait.get("target") == outcome.target
                and (prev_wait.get("handle") or "") == (outcome.handle or "")
                and prev_wait.get("until") == (outcome.until.isoformat() if outcome.until else "")
                and (prev_wait.get("merge") or {}).get("sha") == outcome.extra.get("merge", {}).get("sha"))
        self.store.outcome(a, "next" if outcome.kind == "next"
                           else "recheck" if rechecks or same else "step" if progressed else "wait",
                           prev_wait.get("ci_progress", "") if progressed else "")
        if met and met[0]:
            self.store.mark(self.agent.name, a.task_id, "met_wake", "")
        if outcome.kind == "next":
            self._stall_consumed_by_next(a)
            before = self.store.mark(self.agent.name, a.task_id, "turn_work")
            after = end_digest if end_digest is not None else self._work_digest(a)
            if before and before[0] and after and before[0] != after:      # unknown is never free
                self.store.event(a.id, "next_work")     # the turn changed HEAD or the diff
            # NEXT has no event to observe after a cap.
            self.store.mark(self.agent.name, a.task_id, "cap_observation", "")
            if self._over_budget(a, task):
                return
            self.life.to_ready(a, no_outcome=0,
                               wake_text=prompts.wake_prompt(task, "you asked to continue (continue_next)")
                               + ("\n" + outcome.extra["hint"] if outcome.extra.get("hint") else ""))
            return
        wait = {"kind": outcome.kind, "target": outcome.target, "handle": outcome.handle,
                "line": outcome.line[:400],
                "until": outcome.until.isoformat() if outcome.until else "",
                "since": at,                 # Mesh clock: only comments after this wake the task
                "started": iso(),            # runner clock: age of the wait for its re-checks
                "note": outcome.note}
        if queue_contract:
            wait.update(kind="queue", until="", queue_request=queue_wait.new_request(a.task_id, queue_contract))
        if native_receiver is not None:
            wait["native_receiver"] = native_receiver
        if outcome.typed.get("wait_id"):
            # the Mesh wait this attempt now observes: resolved on Mesh when the attempt leaves it
            # (``_resolve_left_wait``); kept on the attempt so it survives a restart
            wait["mesh_wait_id"] = outcome.typed["wait_id"]
            if outcome.typed.get("server_observed") is True:
                wait["server_observed"] = True
        if mesh_ask:
            for key in ("decision_request_id", "human_gate_ref"):
                if outcome.typed.get(key):
                    wait[key] = outcome.typed[key]
        if receipt_reg:
            wait["receipt_reg"] = receipt_reg["reg_id"]
        if gmail_reg:
            wait["gmail_reg"] = gmail_reg["id"]
        if recovery_reg:
            wait["recovery_reg"] = recovery_reg["reg_id"]
        if lifecycle_reg:
            wait["lifecycle_reg"] = lifecycle_reg["reg_id"]
        if stall_reg:
            wait["stall_reg"] = stall_reg["reg_id"]
        for key in ("ci_change", "mr_state", "watch_comments_by", "converted_from", "external_time", "card_condition",
                    "card_dependency", "card_criterion"):
            if outcome.extra.get(key):
                wait[key] = outcome.extra[key]
        if outcome.kind == "merge":
            wait["merge"] = {**outcome.extra["merge"], "runs": 0}
        if same and prev_wait.get("cap_event_signature"):
            wait["cap_event_signature"] = prev_wait["cap_event_signature"]
        if rechecks:
            wait["rechecks"] = rechecks
        if outcome.kind in ("pipeline", "mr") and self.gitlab is None:
            # Preserve the event and baseline. Missing integration cannot assert a deadline.
            wait["integration_blocked"] = "GitLab observer unavailable"
            if not prev_wait.get("integration_blocked"):
                self._comment(a.task_id, "⚠️ Integration blocked: GitLab observer unavailable for "
                              f"`{outcome.kind}:{outcome.target}`. The event wait is retained with no "
                              "timer/start_after. Restore this lane's GitLab observer or route the "
                              "integration repair to its owner; a timer cannot resolve this dependency.", key=f"gitlab-observer-blocked|{a.id}|{a.turns}")
        if wait["kind"] in ("mr", "pipeline") and self.gitlab is not None and not typed_wait(wait):
            try:
                # what is already there: a result that is final now wakes the wait on the
                # next check (waiting for it would never end); anything else is the
                # baseline a later change is measured against
                seeded = self.gitlab.seed(wait["kind"], outcome.target, now())
                prev = a.wait or {}
                if prev.get("kind") == wait["kind"] and prev.get("target") == outcome.target:
                    # the same wait again after being woken on this very state: the agent
                    # knows it and waits for it to change; do not wake it in a loop
                    if {k: v for k, v in (prev.get("seen") or {}).items() if k in ("pipeline", "mr_pipeline")} \
                            == {k: v for k, v in seeded.get("seen", {}).items() if k in ("pipeline", "mr_pipeline")}:
                        was_final = seeded.pop("settled", None)
                        rewaits = int(prev.get("dead_rewaits", 0) or 0)
                        if was_final and not rewaits:
                            # a wait on a terminal state that nothing will change is a dead
                            # wait (measured: a card re-declared a failed pipeline and slept
                            # on it for hours). Say so once, with the way out.
                            seeded["settled"] = (
                                f"{was_final}; you were already woken on this result and declared the same wait "
                                "again. It is final and will not change, so waiting on it cannot progress: take "
                                "the next action on it (fix and push, retry the pipeline, merge, or ROUTE to "
                                "the holder), or WAIT on a different event")
                            seeded["dead_rewaits"] = 1
                        elif was_final:
                            # Already corrected once: neither a 2h timer nor repeated cap wakeups
                            # can change this terminal result. Require a concrete correction.
                            self._correction_hold(a, task, f"{was_final}; the result remains final. "
                                                  "Take the required action or declare a different real event")
                            return
                    told = (prev.get("seen") or {}).get("no_pipeline_told")
                    if told:
                        seeded.setdefault("seen", {})["no_pipeline_told"] = told
                wait.update(seeded)
            except Exception:
                pass
        # Save the structured target and baseline before a cap finishes this attempt.
        # A finished attempt releases its worktrees: recovery must use a normal new
        # start, never resume paths which the pool may have leased to another writer.
        observable = wait["kind"] in ("pipeline", "mr", "card", "merge")
        if observable:
            self.store.update(a, wait=wait)
        self.store.mark(self.agent.name, a.task_id, "cap_observation", a.id if observable else "")
        if outcome.kind == "decision" and outcome.handle and self._budget_spent(a):
            # A cap requeues the task to wait for new input; the question to an agent must already
            # be filed by then, or nobody is asked and no input can ever arrive. An ``ask_agent``
            # request Mesh opened wakes nobody either: its request card is filed here the same way.
            # Only a plain agent addressee: person asks, unanswerable or invalid asks keep their
            # path (they raise gates and comments that a cap must not trigger).
            try:
                gated = (self._task(a.task_id) or task).get("human_gate")   # a person hold stays authoritative
                matches = {} if gated else self._recipient_matches(outcome.handle)
                addressee = self.effects._resolve_agent(outcome.handle, self.me)
            except MeshError:
                matches, addressee = {}, None
            only = next(iter(matches.values())) if len(matches) == 1 else {}
            if (addressee and only.get("kind") == "agent" and only.get("id") == addressee.get("id")
                    and addressee.get("id") != self.agent_id
                    and not self._unavailable(str(addressee.get("name") or outcome.handle), str(addressee["id"]))
                    and (not wait.get("decision_request_id") or self.effects._typed_question(a, wait))):
                self.effects._file_decision(a, task, wait, self.me)
                if wait.get("decision_request_id"):
                    wait["ask_filed"] = True
        # An accepted ``merge`` wait hands the next step to the runner's own gate, which runs only
        # from the waiting attempt. A cap here would requeue the task to wait for new input
        # instead, and nothing could ever arrive: the merge request's remaining jobs are started
        # by the gate alone. The wait is still counted as an idle wait (so the next idle wait of
        # a session that keeps declaring them is capped), and the NEXT and step budgets still stop it.
        if self._over_budget(a, task, idle_exempt=outcome.kind == "merge"):
            ended = self.store.get(a.id)
            if not ended or ended.state != "failed":
                self.store.mark(self.agent.name, a.task_id, "cap_observation", "")
            return
        self.store.mark(self.agent.name, a.task_id, "cap_observation", "")
        if outcome.kind in ("blocking", "decision") and outcome.handle and not mesh_ask:
            told = self._route_ask(a, task, outcome, wait, at)
            if (self.store.get(a.id) or a).state in ("failed", "completed", "aborted"):
                return
            if told:
                self.life.to_ready(a, no_outcome=0, wake_text=told)
                log.info("%s: #%s ask to @%s not raised by Mesh; told the agent", self.agent.name, a.task8,
                         outcome.handle)
                return
        if mesh_ask and outcome.kind == "decision" and outcome.handle:
            told = self._unserved_typed_ask(a, task, outcome)
            if (self.store.get(a.id) or a).state in ("failed", "completed", "aborted"):
                return
            if told:
                if outcome.typed.get("wait_id"):
                    self._queue_wait_resolve(a, str(outcome.typed["wait_id"]), "cancelled",
                                             f"@{outcome.handle} has no lane in this workspace")
                self.life.to_ready(a, no_outcome=0, wake_text=told)
                log.info("%s: #%s ask_agent to @%s: no lane of it in this workspace; told the agent",
                         self.agent.name, a.task8, outcome.handle)
                return
        if native_receiver is not None:
            # Save the token-free observation fence BEFORE releasing the lease.
            if not self.store.update_with_marks(a, {}, expect=a.state,
                    expect_wait=a.wait, wait=wait):
                return
        self._release_checkout(a)
        self.effects.on_wait(a, task, wait, self.me)
        if wait.get("kind") == "queue":
            req = wait["queue_request"]
            mark = queue_wait.intent(a, req, self.agent_id, time.time())
            marks = {queue_wait.key(req): json.dumps(mark)}
            # turn_started_at is the comment cursor (newest comment's created_at); a source in the
            # task description has no comment, so the spawn time is the evidence the turn read it.
            read = [t for t in (parse_time(a.turn_started_at), parse_time(a.source_read_at)) if t is not None]
            if read and max(read).timestamp() >= req["contract"]["observed_at"]:
                # The turn that just ended read the thread with this request in it: it is
                # the owner's first move, so it is not woken a second time for it.
                marks[queue_wait.delivered_key(self.agent_id, req["contract"])] = "delivered"
                marks[queue_wait.FLOOR_KEY] = queue_wait.raised_floor(
                    self.store, self.agent.name, a.task_id, req["contract"])
            self.life.to_waiting(a, marks=marks, expect=a.state, wait=wait, no_outcome=0)
        else:
            self.life.to_waiting(a, wait=wait, no_outcome=0)
        self.emit("wait", a, wait=wait["kind"], target=wait.get("target") or wait.get("handle") or wait.get("until"))
        log.info("%s: #%s waits: %s %s", self.agent.name, a.task8, wait["kind"],
                 wait.get("target") or wait.get("handle") or wait.get("until"))

    def _defer_outcome_read(self, a: Attempt) -> None:
        """Mesh could not say whether the turn recorded a typed outcome. Settling now would either ask
        the agent again for an outcome it may have recorded, or stand on a marker the typed outcome
        overrides; the attempt is left as it is and ``settle`` runs again on the next tick, as it does
        when the queue source cannot be read. One ``outcome_read_deferred`` event per attempt turn."""
        if self.store.claim(self.agent.name, a.task_id, "outcome_read_deferred", f"{a.id}:{a.turns}"):
            self.store.event(a.id, "outcome_read_deferred", f"turn {a.turns}")
            self.emit("outcome_read_deferred", a)
            log.info("%s: #%s turn outcome unreadable on Mesh; settling again on the next tick",
                     self.agent.name, a.task8)

    def _count_outcome(self, a: Attempt, read: OutcomeRead, outcome: Outcome | None) -> None:
        """How the turn ended, counted once per attempt turn (a settle that runs again for the same
        turn is not counted again): an ``outcome_source`` event and the in-process totals per
        (source, harness) that ``status.json`` shows. They measure the move from marker lines to the
        typed turn commands; the only sources are ``typed`` and ``none``."""
        if not self.store.claim(self.agent.name, a.task_id, "outcome_source", f"{a.id}:{a.turns}"):
            return
        source = read.source if outcome is not None else "none"
        detail = {"source": source, "kind": outcome.kind if outcome is not None else "none",
                  "harness": a.harness}
        self.store.event(a.id, "outcome_source", json.dumps(detail))
        self.emit("outcome_source", a, outcome=detail)          # "kind" is the event's own field there
        with self._outcome_sources_lock:
            self._outcome_sources[(source, a.harness)] += 1

    def outcome_sources(self) -> dict[str, dict[str, int]]:
        """Turns settled since start, by outcome source and harness: {source: {harness: n}}."""
        with self._outcome_sources_lock:
            counts = dict(self._outcome_sources)
        out: dict[str, dict[str, int]] = {}
        for (source, harness), n in counts.items():
            out.setdefault(source, {})[harness] = n
        return out

    @staticmethod
    def _manual_wait_allowed(a: Attempt, task: dict | None, outcome: Outcome) -> bool:
        """A manual wait names this card itself and stands only on a card a lead labelled
        ``wake:manual``: without that decision it would be a silent park."""
        labels = {str(l.get("name") if isinstance(l, dict) else l).casefold()
                  for l in (task or {}).get("labels") or []}
        return outcome.target == a.task8 and "wake:manual" in labels

    def _own_review_resent(self, a: Attempt, outcome: Outcome | None, comments: list[dict]) -> bool:
        """A review-mode turn on the agent's own work ended with ``finish_task to=review``: Mesh
        recorded the outcome but the card was already in review, so nothing moved. A reviewer's
        to=review on someone else's card is not this: it stays a correction."""
        return (a.mode == "review" and outcome is not None and outcome.kind == "unparsed"
                and (outcome.typed or {}).get("kind") == "review"
                and self._own_work(a.task_id, comments) is not None)

    def _no_outcome(self, a: Attempt, task: dict, outcome: Outcome | None, late: str = "",
                    seen: str = "") -> None:
        """The turn ended without a declaration the runner can read.

        Misses are counted while unbroken by a readable outcome, across lanes. The first is
        corrected in the same session (``max_no_outcome``). A malformed time WAIT repeated after
        that correction becomes a correction hold (no timer). Otherwise the second in a row sends
        the task back to todo with the same lane until new input arrives (no timer). From the
        ``no_outcome_route_after``-th in a row it goes to the lead, unless it already went up for
        this reason: the lead that receives it never hands it further up.

        ``late`` (the command's created_at): the command was recorded after its turn had been settled,
        counted and corrected as "no outcome", and this runner cannot act on it either. The correction
        stands, now naming what was recorded; nothing is counted twice for the one turn.

        ``seen`` (created_at of the row this settle read): the window for a late command opens after it,
        so the row already counted here is never read again as the late one."""
        line = outcome.line if outcome else ""
        got = self.store.mark(self.agent.name, a.task_id, "compactions")
        compacted = bool(got and got[0].startswith(a.id + ":") and got[0].split(":")[1] not in ("", "0"))
        # a review session's first prompt carries the review protocol, not the outcome contract: the
        # pointer to "the contract in this session's first prompt" would point at nothing there
        prompt = prompts.no_outcome_prompt(task, line, outcome.note if outcome else "", merge=self.merge_enabled,
                                           full=compacted or a.mode == "review")
        if late:
            self.store.event(a.id, "late_outcome_refused", line.strip()[:200])
            self.life.to_ready(a, marks={NO_OUTCOME_WINDOW: json.dumps(
                {"attempt": a.id, "turn": a.turns, "since": late})}, wake_text=prompt)
            return
        self.store.event(a.id, "no_outcome", line.strip()[:200])
        misses = self.store.events_since_readable(a.task_id, "no_outcome")
        routed = self.store.events_on_task(a.task_id, "no_outcome_routed") > 0   # survives readable outcomes
        last = f" (last: `{line.strip()[:160]}`)" if line else ""
        if not routed and misses >= self.cfg.no_outcome_route_after:
            self._give_up_no_outcome(a, task, f"the session ended without a readable outcome {misses} turns in a row" + last)
            return
        if a.no_outcome < self.cfg.max_no_outcome:
            # An interactive session can go on after this settle and record a command: from this turn's
            # start on it is this turn's outcome, read before the correction is issued and at its settle.
            since = a.turn_started_at
            if (read := parse_time(seen)) is not None and ((start := parse_time(since)) is None or read > start):
                since = seen
            self.life.to_ready(a, marks={NO_OUTCOME_WINDOW: json.dumps(
                {"attempt": a.id, "turn": a.turns, "since": since})},
                no_outcome=a.no_outcome + 1, wake_text=prompt)
            return
        why = f"{misses} turns in a row ended without a readable outcome" + last
        if outcome and outcome.kind == "unparsed" and (outcome.typed or {}).get("wait_kind") == "time":
            # a time wait Mesh recorded but this runner refuses (no timezone, no published source, a
            # dependency or poll dressed as a time event), declared again after the correction
            self._correction_hold(a, task, f"{why}; {outcome.note}")
            return
        if (a.mode == "work"
                and self._requeue_on_event(task, "no outcome", "🔁 NO OUTCOME", why, a, keep_lane=True)):
            return
        if not routed:
            self._give_up_no_outcome(a, task, why)
            return
        # already handed up for this reason and nothing to wait on: the receiving lead keeps it in todo
        self._to_todo(a, task)
        self._finish(a, "failed", f"no readable outcome: {why}")
        self._comment(a.task_id, f"NO OUTCOME: {why}; already handed up for this, so it stays here. "
                                 "Back in todo until someone writes here.", key=f"no-outcome|{a.id}|{a.turns}")

    def _give_up_no_outcome(self, a: Attempt, task: dict, why: str) -> None:
        # the only give-up whose hold waits for a comment (no cooldown): with nobody above, it starts again
        self._give_up(a, task, why, refeed=True)
        ended = self.store.get(a.id)
        if ended and (ended.note or "").startswith("routed to lead"):
            # only a card that really went up is marked; the lead that receives it never hands it on
            self.store.event(a.id, "no_outcome_routed", why[:200])

    def _already_posted(self, a, body: str) -> bool:
        """Whether this agent already left exactly ``body`` on the task. An unreadable thread is
        False: posting once more is the lesser harm than dropping the note."""
        try:
            return any(c.get("author_id") == self.agent_id and (c.get("body") or "").strip() == body.strip()
                       for c in self.mesh.comments(a.task_id))
        except MeshError:
            return False

    def _recipient_matches(self, handle: str) -> dict:
        """The workspace recipients a handle names, keyed (kind, id). An agent's service user
        shares its slug ("Example (QA Mesh)" next to agent Example): that pair counts as the agent."""
        rows = self.mesh.workspace_recipients(self.me.get("workspace_id", ""), handle)
        key = handle.casefold()
        matches = {(row.get("kind"), row.get("id")): row for row in rows
                   if str(row.get("slug") or "").casefold() == key
                   or (row.get("kind") == "agent"
                       and str(row.get("display_name") or "").casefold() == key)}
        if len(matches) > 1:
            # An agent's service user shares its slug ("Example (QA Mesh)" next to agent
            # Example). `WAIT decision` is addressed to an agent; a person is asked by
            # `❓ Blocking`. Mesh marks a service user (is_service_user + agent_id), so a
            # same-slug person, whatever their display name, stays ambiguous.
            agents = [row for row in matches.values() if row.get("kind") == "agent"]
            if len(agents) == 1:
                others = [row for row in matches.values() if row is not agents[0]]
                if len(others) == 1 and all(row.get("kind") == "user"
                                 and row.get("is_service_user") is True
                                 and row.get("agent_id") == agents[0].get("id")
                                 for row in others):
                    matches = {(agents[0]["kind"], agents[0]["id"]): agents[0]}
        return matches

    def _route_ask(self, a: Attempt, task: dict, outcome: Outcome, wait: dict, at: str) -> str:
        """Who a question goes to; sets ``wait["kind"]``. Returns a wake text when the
        agent must hear back at once, else ''.

        An agent is asked through a decision request (effects), never a human gate.
        A person is asked only by Mesh: it raises the gate from the ``❓ Blocking``
        line of the agent's comment after checking that the question was not
        answered already. The runner never sets the gate itself: such a gate skips
        that check, carries no question and only a person can lift it. A refused repeat
        ask, a shadow-mode lead or an ask to an agent must not enter human triage.
        When Mesh raised nothing, the agent is told why,
        once per reason; after that the wait holds until someone comments."""
        # A real gate remains authoritative even if this turn names a bad handle
        # or the roster is unavailable. Never bypass an existing human hold.
        try:
            fresh = self._task(a.task_id) or task
        except MeshError:
            fresh = task
        if fresh.get("human_gate"):
            wait["kind"] = "blocking"
            return ""
        try:
            matches = self._recipient_matches(outcome.handle)
            if len(matches) != 1:
                reason = "ambiguous recipient" if matches else "unknown recipient"
                return self._invalid_ask(a, task, outcome.handle, reason)
            recipient = next(iter(matches.values()))
            if recipient.get("kind") == "agent":
                addressee = self.effects._resolve_agent(outcome.handle, self.me)
                if not addressee or addressee.get("id") != recipient.get("id"):
                    unable = "recipient agent is not resolvable by this runner"
                elif addressee.get("id") == self.agent_id:
                    unable = "it is the asking agent itself"
                else:
                    unable = self._unavailable(str(addressee.get("name") or outcome.handle), str(addressee["id"]))
                if unable:
                    # nobody would ever answer: the project lead decides (no timer involved)
                    if self.cfg.unanswerable_ask_to_lead and self._ask_to_lead(
                            a, task, outcome, wait, recipient.get("id"), unable):
                        return ""
                    if (not addressee or addressee.get("id") != recipient.get("id")
                            or addressee.get("id") == self.agent_id or unable.startswith(NO_LANE_HERE)):
                        # a question to yourself, or to an agent no lane of which serves this workspace,
                        # is answered by nobody, and there is no lead to take it: waiting would park the
                        # card (and whatever waits on it) for good
                        return self._invalid_ask(a, task, outcome.handle, unable)
                wait["kind"] = "decision"
                return ""
            if recipient.get("kind") != "user":
                return self._invalid_ask(a, task, outcome.handle, "unsupported recipient kind")
            # before the lead redirect: a soft-classified login question is the registry's too
            told = self._login_ask_refusal(a, task, outcome)
            if told:
                return told
            if outcome.kind == "decision" and (outcome.note or "").strip():
                redirect = self._person_ask_redirect(task, outcome, recipient)
                if redirect and self._ask_to_lead(a, task, outcome, wait, recipient.get("id"), redirect[0],
                                                  soft=redirect[1]):
                    return ""
        except MeshError:
            return self._invalid_ask(a, task, outcome.handle, "recipient roster unavailable; identity unverified")
        wait["kind"] = "decision"
        wait["person_ask"] = True
        # An empty question raises nothing: there is no text to show the person, so no `❓ Blocking`
        # line is posted, no gate is raised and the question is neither classified nor redirected to
        # the lead (both need the text). It stays a person-ask decision wait, which wake.py re-checks
        # on a bounded interval ("no human gate or agent request stands behind it").
        if outcome.kind == "decision" and (outcome.note or "").strip():
            # `WAIT decision:@person` is the agent's question to a person in the wrong
            # form: Mesh raises nothing from it and nobody would ever see it. Put the
            # question where Mesh reads it, the agent's own `❓ Blocking` line, once per
            # question; Mesh still decides (answered already, gate) and a refusal is
            # told to the agent below.
            asked = hashlib.sha1(f"{outcome.handle.casefold()}\n{outcome.note.strip()}".encode()).hexdigest()[:12]
            posted = ((self.store.mark(self.agent.name, a.task_id, "ask_posted") or ("",))[0] or "").split(",")
            if asked not in posted:
                try:
                    self.mesh.add_comment(
                        a.task_id, f"Вопрос из `WAIT decision:@{outcome.handle}` — адресат человек, "
                                   f"поднимаю как запрос.\n\n❓ Blocking @{outcome.handle}: {outcome.note.strip()}",
                        key=f"ask|{a.task_id}|{len([p for p in posted if p])}")
                    # remembered only once delivered: a refused or failed POST is retried
                    # on the next turn, and every question and addressee is kept, not the last
                    self.store.mark(self.agent.name, a.task_id, "ask_posted", ",".join([*posted, asked]).strip(","))
                    fresh = self._task(a.task_id) or fresh
                except MeshError as e:
                    log.warning("%s: ask #%s: post: %s", self.agent.name, a.task8, e)
                if fresh.get("human_gate"):
                    wait["kind"] = "blocking"
                    return ""
        since = parse_time(at)
        refusal = next((c for c in reversed(self._comments(a.task_id))
                        if (c.get("system_code") == "repeat_ask_refused"
                            or (c.get("body") or "").startswith(("🔁 Auto: human_gate not armed", "🔒 Gate on ")))
                        and (since is None or (parse_time(c.get("created_at")) or since) >= since)), None)
        # keyed on what was refused, not on the notice: Mesh posts a new notice (new id)
        # for every repeat of the same already-answered question
        params = (refusal or {}).get("system_params") or {}
        reason = (f"refused:{params.get('answered_at') or (refusal.get('body') or '')[:300]}" if refusal
                  else f"no-marker:{outcome.kind}")
        prev = self.store.mark(self.agent.name, a.task_id, "ask_not_raised")
        if prev and prev[0] == reason:
            # Mesh refused the gate: no person event exists. Surface the routing failure and
            # stop this attempt without a guessed 6h schedule or another automatic prompt loop.
            wait.pop("person_ask", None)
            self._correction_hold(a, task, f"integration blocked: ask to @{outcome.handle} was not raised by Mesh; "
                                  "repair the recipient/gate route or act on the existing answer. "
                                  "No retry timer was created")
            return ""
        self.store.mark(self.agent.name, a.task_id, "ask_not_raised", reason)
        return prompts.ask_not_raised_prompt(task, outcome.handle, (refusal or {}).get("body") or "")

    def _login_ask_refusal(self, a: Attempt, task: dict, outcome: Outcome) -> str:
        """A question to a person about logging in that the account registry already answers
        (live session, a command, SSO) goes back to the lane once with the registry's facts, on
        any harness: the Claude add_comment hook covers only Claude lanes. The check is the
        configured command; a failure of it, or the same question declared again, lets the
        question through, so a person is never lost behind it."""
        argv, note = self.cfg.login_ask_check, (outcome.note or "").strip()
        if not argv or outcome.kind != "decision" or not note:
            return ""
        asked = hashlib.sha1(note.encode()).hexdigest()[:12]
        prev = self.store.mark(self.agent.name, a.task_id, "login_ask_refused")
        if prev and prev[0] == asked:
            return ""
        try:
            res = subprocess.run([*argv, "--task", a.task8], input=note, capture_output=True, text=True,
                                 timeout=30)
        except (OSError, ValueError, subprocess.SubprocessError) as e:   # ValueError: undecodable output
            log.warning("%s: #%s login-ask check: %s", self.agent.name, a.task8, e)
            return ""
        if res.returncode != 10 or not res.stdout.strip():
            return ""
        self.store.mark(self.agent.name, a.task_id, "login_ask_refused", asked)
        log.info("%s: #%s login ask to @%s answered by the registry; told the agent", self.agent.name,
                 a.task8, outcome.handle)
        return prompts.login_ask_refused_prompt(task, outcome.handle, res.stdout)

    def _person_ask_redirect(self, task: dict, outcome: Outcome, recipient: dict) -> tuple[str, bool] | None:
        """(why, soft) when a question to this person goes to the project lead instead of
        raising a human gate; None when the person is asked. A configured test or service user is
        never asked. A soft question (no hard rule of asks.py) goes to the lead."""
        slug = str(recipient.get("slug") or "").casefold()
        flagged = any(recipient.get(k) is True for k in ("is_test", "is_service", "is_bot", "test_user"))
        if self.cfg.unanswerable_ask_to_lead and (flagged or slug in self.cfg.unanswerable_users):
            return f"@{outcome.handle} is a test or service account that does not answer", False
        verdict = asks.classify(outcome.note, task.get("labels"), self.cfg.hard_ask_patterns,
                                self.cfg.hard_ask_labels)
        if verdict.hard:
            return None
        return f"soft question ({verdict.rule})", True

    def _ask_to_lead(self, a: Attempt, task: dict, outcome: Outcome, wait: dict, asked_id: str | None,
                     why: str, soft: bool = False) -> bool:
        """Put the question to the project lead as an agent decision request (effects files it
        from the wait's ``handle``), with a comment on the card saying whom and why. The card waits
        for the lead's answer like for any agent, on the event and never on a timer. False when no
        lead can take it: the caller then behaves as it always did."""
        try:
            leads, _ = self._lead_chain(task)
        except MeshError:
            return False
        leads = [x for x in leads if x.get("id") and x.get("id") != asked_id]
        lead = next((x for x in leads if not self._unavailable(str(x.get("name") or ""), str(x.get("id") or ""))),
                    None)
        # a lead this runner does not run may still be driven from elsewhere; a paused one is not, nor one
        # whose lanes here all serve other workspaces
        lead = lead or next((x for x in leads if x.get("name")
                             and self._unavailable(str(x["name"]), str(x.get("id") or ""))
                             == "it is not run by this runner"), None)
        if not lead or not lead.get("name"):
            return False
        wait.update(kind="decision", handle=str(lead["name"]), asked_handle=outcome.handle, redirected=why[:200])
        wait.pop("person_ask", None)
        key = hashlib.sha1(f"{outcome.handle.casefold()}\n{(outcome.note or '').strip()}\n{lead['name']}"
                           .encode()).hexdigest()[:12]
        told = (self.store.mark(self.agent.name, a.task_id, "ask_redirected") or ("",))[0]
        if told != key:
            self.store.mark(self.agent.name, a.task_id, "ask_redirected", key)
            self._comment(a.task_id,
                          f"Question to @{outcome.handle} goes to the project lead @{lead['name']}: {why}."
                          + (" Decided by lead, owner may override by commenting here." if soft else
                             f" @{lead['name']} answers with a comment on this card."), key=f"ask-lead|{a.id}|{a.turns}")
        log.info("%s: #%s ask to @%s redirected to lead %s: %s", self.agent.name, a.task8, outcome.handle,
                 lead["name"], why)
        return True

    def _unserved_typed_ask(self, a: Attempt, task: dict, outcome: Outcome) -> str:
        """An ``ask_agent`` question (Mesh already opened the request) to an agent that is run here, but by no
        lane in this workspace: its request card would sit in a queue nobody polls. The agent hears at once,
        the way ``_route_ask`` tells it about an unroutable marker ask; no card is filed. '' = deliver as
        usual: the addressee has a lane here, or it cannot be told (a failed read, an agent not run here, a
        lane whose key is not read yet)."""
        try:
            addressee = self.effects._resolve_agent(outcome.handle, self.me)
        except MeshError:
            return ""                             # the card path retries the lookup
        if not addressee or not addressee.get("id") or addressee.get("id") == self.agent_id:
            return ""
        unable = self._unavailable(str(addressee.get("name") or outcome.handle), str(addressee["id"]))
        if not unable.startswith(NO_LANE_HERE):
            return ""
        return self._invalid_ask(a, task, outcome.handle, unable)

    def _invalid_ask(self, a: Attempt, task: dict, handle: str, reason: str) -> str:
        """One correction per attempt, then a visible release, never a silent WAIT.

        This also bounds roster outages: at most two lookups/turns before the
        normal failed-attempt gate applies its comment/cooldown policy.
        """
        if reason.startswith(NO_LANE_HERE):
            text = (f"Task #{a.task8}: cannot route recipient @{handle}: {reason}. No request card was filed. "
                    "Ask an agent that answers in this workspace, ask a person with ask_human, choose a real "
                    "card/event to wait on, or make the decision and continue.")
        else:
            text = (f"Task #{a.task8}: cannot route recipient @{handle}: {reason}. No human ask was posted. "
                    "Use an exact workspace agent name or user slug, choose a real card/event to wait on, "
                    "or make the decision and continue. Local helper types are not workspace recipients.")
        previous = self.store.mark(self.agent.name, a.task_id, "ask_invalid")
        if not previous or previous[0] != a.id:
            self.store.mark(self.agent.name, a.task_id, "ask_invalid", a.id)
            return "[runner] " + text
        # Keep the diagnostic visible without transferring ownership to an
        # arbitrary person/agent. The normal failure cooldown applies.
        self._to_todo(a, task)
        self._finish(a, "failed", f"invalid recipient: {reason}")
        self._comment(a.task_id, text + " Repeated invalid/unverified recipient; released until a new comment or the failure cooldown passes.", key=f"invalid-ask|{a.id}|{a.turns}")
        return ""

    def _switch_on_auth(self, a: Attempt, profile: str, current_route: bool = False) -> bool:
        """Optional policy: transient routing probes back off to once per 15 minutes.

        Exit 78 is a permanent policy/config hold; all other failures are transient.
        No probe clears authentication or creates a provider turn.

        A successful route is not final: when the lane's fresh spawn environment is
        on the held profile again (an operator pin or a pool restore returned it),
        the lane is routed again once the backoff has passed. A turn that launched
        before the route (``current_route`` false) never re-routes: the next spawn
        re-checks the lane's current environment.
        """
        if not self.agent.on_auth_command or not auth.held(self.store, profile):
            return False
        if a.harness == "codex":
            return False                       # the fallback IS codex: repair the login, then clear-auth-hold
        if self.agent.harness != "codex" and "codex" not in self.alt_adapters:
            return False                       # no runnable fallback adapter
        unknown = self.store.mark(self.agent.name, a.task_id, "auth_unknown")
        try:
            unknown = json.loads(unknown[0]) if unknown and unknown[0] else {}
        except ValueError:
            unknown = {}
        if isinstance(unknown, dict) and unknown.get("attempt") == a.id and unknown.get("profile") == profile:
            return False                       # cannot attribute a pre-upgrade failure
        key = auth.PREFIX + profile
        mark = self.store.mark(self.agent.name, key, "auth_route_attempt")
        try:
            prior = json.loads(mark[0]) if mark and mark[0] else {}
        except ValueError:
            prior = {"routed": True}   # old once-only marker remains conservative
        if prior.get("routed") and not current_route:
            return False                       # launched before the route; the next spawn re-checks
        if prior.get("permanent") or prior.get("retry_at", 0) > time.time():
            suffix = ("permanent routing hold" if prior.get("permanent") else
                      "routed, still on this profile; re-route after backoff" if prior.get("routed") else
                      "routing retry after backoff")
            self.store.update(a, note=f"authentication held; fallback attempt {prior.get('tries', 0)}; {suffix}")
            return False
        tries = prior.get("tries", 0) + 1
        state = {"tries": tries, "retry_at": time.time() + min(900, GATE_HOLD_SECONDS * 2 ** min(tries - 1, 4))}
        self.store.mark(self.agent.name, key, "auth_route_attempt", json.dumps(state))
        env = dict(os.environ, MESH_RUNNER_AGENT=self.agent.name, MESH_RUNNER_TASK=a.task_id,
                   MESH_RUNNER_AUTH_PROFILE=profile, MESH_RUNNER_MODE=a.mode)
        try:
            res = progress.run(self.agent.on_auth_command, text=True, timeout=120, env=env)
        except (OSError, subprocess.TimeoutExpired) as exc:
            log.warning("%s: on-auth command failed: %s", self.agent.name, type(exc).__name__)
            self.store.event(a.id, "auth_switch", "command_failed")
            self.store.update(a, note=f"authentication held; fallback {type(exc).__name__}; attempt {tries}")
            return False
        self.store.event(a.id, "auth_switch", f"rc={res.returncode}")
        if res.returncode == 0:
            state["routed"] = True
            self.store.mark(self.agent.name, key, "auth_route_attempt", json.dumps(state))
            log.info("%s: #%s authentication held; operator routed next turn", self.agent.name, a.task8)
        else:
            state["permanent"] = res.returncode == 78
            self.store.mark(self.agent.name, key, "auth_route_attempt", json.dumps(state))
            suffix = "permanent routing hold" if state["permanent"] else "routing retry after backoff"
            self.store.update(a, note=f"authentication held; fallback rc={res.returncode}; attempt {tries}; {suffix}")
        return res.returncode == 0

    def _route_limit(self, a: Attempt, limit: dict | None, text) -> bool:
        """A provider limit: ask account routing to switch; True when it did. A routing command that
        ran and found no other account holds the resume (``_hold_unswitched_limit``). Without a
        routing command, or when it could not run, the resume goes through capacity admission as
        before: the start gate may still select an account."""
        switched = self._switch_on_limit(a, limit)
        if switched:
            self._end_limit_streak(a)
        elif switched is False:
            self._hold_unswitched_limit(a, limit, text())
        return bool(switched)

    def _switch_on_limit(self, a: Attempt, limit: dict | None = None) -> bool | None:
        """Ask the operator's command to move the agent to another account or
        profile. Exit 0 means it did (True); the next spawn reads the new environment. False: the
        command ran and switched nothing; None: no command, or it could not run.
        ``limit``: the provider's typed verdict of a headless turn (``rate_limit_event``); its window
        and reset time go to the command, so the account returns at ``resetsAt``, not by a guess."""
        if not self.agent.on_limit_command:
            return None
        env = dict(os.environ, MESH_RUNNER_AGENT=self.agent.name, MESH_RUNNER_TASK=a.task_id, MESH_RUNNER_MODE=a.mode)
        if a.harness in neurohub.PROVIDERS:
            launch = self.store.mark(self.agent.name, a.task_id, "turn_launch")
            try:
                facts = json.loads(launch[0]) if launch and launch[0] else {}
            except ValueError:
                facts = {}
            account = f"{a.harness}/neurohub"
            if (not isinstance(facts, dict) or facts.get("attempt") != a.id or facts.get("turn") != a.turns
                    or facts.get("account_ref") != account or facts.get("billing_mode") != "api"):
                return False
            generation = neurohub.route_generation({neurohub.ROUTE_GENERATION_VAR: facts.get("route_generation")})
            if not generation:
                return False
            env.update(MESH_RUNNER_LIMIT_SOURCE="neurohub_quota", MESH_RUNNER_LIMIT_ACCOUNT=account,
                       MESH_RUNNER_LIMIT_ATTEMPT=a.id, MESH_RUNNER_LIMIT_TURN=str(a.turns),
                       MESH_RUNNER_LIMIT_ROUTE_GENERATION=generation)
            env.pop("MESH_RUNNER_LIMIT_WINDOW", None)
            env.pop("MESH_RUNNER_LIMIT_RESETS_AT", None)
        elif limit:
            env["MESH_RUNNER_LIMIT_SOURCE"] = "rate_limit_event"
            env["MESH_RUNNER_LIMIT_WINDOW"] = str(limit.get("rate_limit_type") or "")
            if limit.get("resets_at"):
                env["MESH_RUNNER_LIMIT_RESETS_AT"] = str(int(limit["resets_at"]))
        try:
            res = progress.run(self.agent.on_limit_command, text=True, timeout=120, env=env)
        except (OSError, subprocess.TimeoutExpired) as e:
            log.warning("%s: on-limit command: %s", self.agent.name, e)
            return None
        self.store.event(a.id, "limit_switch", f"rc={res.returncode} {res.stdout.strip()[:200]}")
        self.emit("limit", a, switched=res.returncode == 0, detail=res.stdout.strip()[:200])
        # format read by fiddler-exporter (_ONLIMIT_RE): the card is named by the hold line that follows
        log.info("%s: provider limit; on-limit command rc=%s %s", self.agent.name, res.returncode,
                 res.stdout.strip()[:120])
        return res.returncode == 0

    def _hold_unswitched_limit(self, a: Attempt, limit: dict | None, text: str) -> None:
        """Account routing found no other account: resuming now meets the same exhausted one (21.11:
        76 resumes 20 s apart). Hold this attempt's resume until the window's reset when the provider
        named it, else for a pause that grows with each limit in a row on the task. Runner-internal:
        the card keeps its status, no task wait and no ``start_after``; a turn without an error ends
        the streak."""
        name, tid = self.agent.name, a.task_id
        mark = self.store.mark(name, tid, "limit_hold_n")
        try:
            streak = int(mark[0]) + 1 if mark and mark[0] else 1
        except ValueError:
            streak = 1
        self.store.mark(name, tid, "limit_hold_n", str(streak))
        at = now().astimezone()                         # a notice without a zone speaks the host's local time
        reset, source = limit_hold.reset_time(limit, text, at)
        delay = limit_hold.hold_seconds(streak, reset, at)
        until = time.monotonic() + delay
        if until > self._resume_hold.get(a.id, 0):      # a longer hold set meanwhile stands
            self._set_resume_hold(a, until, "provider limit, no account to switch to")
        # a confirmed pool or route change (invalidate_capacity_holds) may bring capacity before the reset
        self._capacity_resume.add(a.id)
        # the deadline outlives a runner restart: read back by _resume_hold_until
        self._limit_hold_tasks[a.id] = tid
        self._limit_hold_read.add(a.id)
        self.store.mark(name, tid, "limit_hold_until", json.dumps(
            {"attempt": a.id, "until": iso(at + dt.timedelta(seconds=delay))}))
        self.store.event(a.id, "limit_hold", json.dumps(
            {"seconds": delay, "streak": streak, "reset_at": iso(reset) if reset else None,
             "source": source or "backoff"}))
        log.info("%s: #%s provider limit, no account to switch to: resume held %d s (%s, %d in a row)",
                 name, a.task8, delay, f"reset {iso(reset)} from {source}" if reset
                 else f"no reset known{', ' + source if source else ''}", streak)

    def _end_limit_streak(self, a: Attempt) -> None:
        for key in ("limit_hold_n", "limit_hold_until"):
            if (self.store.mark(self.agent.name, a.task_id, key) or ("",))[0]:
                self.store.mark(self.agent.name, a.task_id, key, "")

    def _resume_hold_until(self, a: Attempt) -> float:
        """The attempt's resume hold (monotonic), with a provider-limit hold persisted before a runner
        restart read back once per process: the restarted runner waits for the same reset."""
        if a.id not in self._limit_hold_read:
            self._limit_hold_read.add(a.id)
            mark = self.store.mark(self.agent.name, a.task_id, "limit_hold_until")
            try:
                rec = json.loads(mark[0]) if mark and mark[0] else None
            except ValueError:
                rec = None
            until = parse_time(rec.get("until")) if isinstance(rec, dict) and rec.get("attempt") == a.id else None
            left = (until - now()).total_seconds() if until else 0
            if left > 0:
                hold = time.monotonic() + left
                if hold > self._resume_hold.get(a.id, 0):
                    self._set_resume_hold(a, hold, "provider limit, no account to switch to")
                self._capacity_resume.add(a.id)
                self._limit_hold_tasks[a.id] = a.task_id
                log.info("%s: #%s provider-limit hold read back: resume held %d s more",
                         self.agent.name, a.task8, left)
        if a.id not in self._start_pause_read:
            self._start_pause_read.add(a.id)
            mark = self.store.mark(self.agent.name, a.task_id, START_PAUSE)
            try:
                rec = json.loads(mark[0]) if mark and mark[0] else None
            except ValueError:
                rec = None
            until = parse_time(rec.get("until")) if isinstance(rec, dict) and rec.get("attempt") == a.id else None
            left = min((until - now()).total_seconds(), start_hold.PAUSE_SECONDS) if until else 0
            if left > 0 and time.monotonic() + left > self._resume_hold.get(a.id, 0):
                self._set_resume_hold(a, time.monotonic() + left,
                                      f"{a.harness} CLI refused to start; retry after a pause")
        retry = (a.wait or {}).get("interactive_prompt_intent") or {}
        retry_after = retry.get("neurohub_retry_after")
        if type(retry_after) in (int, float):
            left = retry_after - time.time()
            if left > 0 and time.monotonic() + left > self._resume_hold.get(a.id, 0):
                self._set_resume_hold(a, time.monotonic() + left, "NeuroHub provider retry delay")
        return self._resume_hold.get(a.id, 0)

    def _note_resume_human_hold(self, a: Attempt, task: dict, reason: str, gate: dict) -> None:
        """The start gate refused this resume for a person's decision on this card only (exit 76): as at the
        start (``_gate_hold``), the refusal stands until the card changes (an answer), its declared wake file
        changes, or TASK_HOLD_SECONDS pass, instead of a new env build and gate run every GATE_HOLD_SECONDS."""
        if not (self._gate_task_only and reason.startswith(GATE_PUBLIC_REASONS["human"])):
            self._resume_gate_hold.pop(a.id, None)
            return
        wake = hold_wake(gate)
        ttl = HOLD_WAKE_GUARD_SECONDS if wake else TASK_HOLD_SECONDS
        self._resume_gate_hold[a.id] = (reason, time.monotonic() + ttl, self._gate_signature(task), wake)

    @staticmethod
    def _gate_signature(task: dict | None) -> str:
        """What an answer changes on a gated card: its update time, the gate flag and the gate's details
        (a decision posted or claimed may move ``human_gate_info`` without ``updated_at``)."""
        t = task or {}
        return json.dumps([t.get("updated_at") or "", t.get("human_gate"), t.get("human_gate_info")],
                          sort_keys=True, default=str)

    def _resume_gate_first(self, a: Attempt, task: dict) -> str:
        """A card with an open human gate asks the start gate BEFORE the env build: the gate needs no env,
        and a refusal for a person's decision then costs no env build at all, not one per refusal. Any other
        answer is handed back (the reservation released) and the ordinary path asks again after the build."""
        reason, gate = self._gate("reserve", a.task_id, a.mode, a)
        if reason and self._gate_task_only and reason.startswith(GATE_PUBLIC_REASONS["human"]):
            self._turn_end(a.task_id, a.mode, a, gate, "held")
            if a.checkout.get("token"):
                self._release_checkout(a)
            self._note_resume_human_hold(a, task, reason, gate)
            return reason
        self._turn_end(a.task_id, a.mode, a, gate, "held" if reason else "not-started")
        return ""

    def _resume_human_hold(self, a: Attempt, task: dict) -> str:
        """The standing human-decision refusal of this resume ('' = none or lifted: ask the gate again)."""
        held = self._resume_gate_hold.get(a.id)
        if not held:
            return ""
        reason, until, updated, wake = held
        woke = bool(wake) and read_hold_wake(wake[0]) not in (None, wake[1])
        if time.monotonic() < until and updated == self._gate_signature(task) and not woke:
            return reason
        self._resume_gate_hold.pop(a.id, None)
        return ""

    def _set_resume_hold(self, a: Attempt, until: float, reason: str = "") -> None:
        """Record a local resume backoff and its public reason for runtime_state."""
        self._resume_hold[a.id] = until
        if reason:
            self._resume_hold_reason[a.id] = reason

    def _clear_resume_hold(self, attempt_id: str) -> None:
        """Clear both the resume hold deadline and its published reason."""
        self._resume_hold.pop(attempt_id, None)
        self._resume_hold_reason.pop(attempt_id, None)

    def _resume_holds(self, attempts: list[Attempt]) -> dict[str, str]:
        """Active hold reasons for ``ready`` attempts so ``effects.publish`` reports ``stopped``
        (e.g. ``reason_code: "human_gate"``) instead of a misleading ``queued``."""
        ready_ids = {a.id for a in attempts if a.state == "ready"}
        for aid in [k for k in self._resume_hold_reason if k not in ready_ids]:
            del self._resume_hold_reason[aid]
        for aid in [k for k in self._resume_gate_hold if k not in ready_ids]:
            del self._resume_gate_hold[aid]
        holds: dict[str, str] = {}
        paused = self.paused()
        disk = self.pool.disk_hold()
        mono = time.monotonic()
        for a in attempts:
            if a.state != "ready":
                continue
            reason = ""
            if mono < self._resume_hold_until(a):
                reason = self._resume_hold_reason.get(a.id, "") or a.note or "resume held"
            else:
                self._resume_hold_reason.pop(a.id, None)
            if not reason:
                if self._branch_blocked(a):
                    reason = "branch checked out in another active slot"
                elif self._maintenance_held(a):
                    reason = "workspace maintenance held"
                elif disk:
                    reason = disk
                elif paused:
                    reason = "paused"
            if reason:
                holds[a.id] = reason
        return holds

    @staticmethod
    def _limit_text(log_path: str | None) -> str:
        """The limit notice the failed turn wrote (its last error result), for the reset it may state."""
        if not log_path:
            return ""
        try:
            events = read_events(Path(log_path))
        except (OSError, ValueError):
            return ""
        for e in reversed(events):
            if e.get("type") == "result" and e.get("is_error"):
                return str(e.get("result") or "")[:500]
        return ""

    def _record_rate_limit(self, a: Attempt, result: TurnResult) -> None:
        """The account windows the provider reported in this turn (``rate_limit_event`` /
        ``unifiedWindows``), as a quota-observation source for this lane's account:
        ``<state_dir>/rate-limits/<agent>.json``. The account is the launch's own login label
        (``auth_launch`` of this attempt and turn), never a later route. Numbers and enums only."""
        if not result.rate_limit:
            return
        launch = self.store.mark(self.agent.name, a.task_id, "auth_launch")
        try:
            meta = json.loads(launch[0]) if launch and launch[0] else {}
        except ValueError:
            meta = {}
        if not isinstance(meta, dict) or meta.get("attempt") != a.id or meta.get("turn") != a.turns:
            return                       # the login of this turn is unknown: no record under a guessed account
        try:
            observed = Path(a.log_path).stat().st_mtime
        except (OSError, TypeError):
            return
        record = {"schema": "lane-rate-limit/v1", "agent": self.agent.name, "harness": a.harness,
                  "launch_mode": self.launch_mode, "account": str(meta.get("account") or ""),
                  "profile": str(meta.get("profile") or ""), "attempt": a.id, "turn": a.turns,
                  "observed_at": int(observed), **result.rate_limit}
        path = self.cfg.state_dir / "rate-limits" / f"{re.sub(r'[^A-Za-z0-9_-]', '_', self.agent.name)}.json"
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=".rl-")
            with os.fdopen(fd, "w") as fh:
                json.dump(record, fh, sort_keys=True)
            os.replace(tmp, path)
        except OSError as e:
            log.warning("%s: rate-limit observation not written: %s", self.agent.name, type(e).__name__)

    def _lead_chain(self, task: dict) -> tuple[list[dict], list[str]]:
        """Leads above this agent for this task, nearest first: its own `lead`, that
        lead's `lead` while it is an agent of this runner, then the project's lead (a
        name or an agent id). Also why a configured lead cannot be used (a name no agent
        of this workspace has: a hand-off cannot reach another workspace)."""
        project_lead = self.cfg.project_leads.get(task.get("project_id", ""), "")
        names, raw = [], self.agent.lead or project_lead
        while raw and raw.casefold() not in {n.casefold() for n in names} and len(names) < 6:
            names.append(raw)
            ours = next((ag for ag in self.cfg.agents if ag.name.casefold() == raw.casefold()), None)
            raw = ours.lead if ours else ""
        if project_lead and project_lead.casefold() not in {n.casefold() for n in names}:
            names.append(project_lead)
        leads, notes = [], []
        for raw in names:
            if raw.casefold() == self.agent.name.casefold():
                continue
            if len(raw) == 36 and raw.count("-") == 4:
                lead = {"id": raw, "name": self.effects.agent_name_by_id(raw, self.me) or raw[:8]}
            else:
                lead = self.effects._resolve_agent(raw, self.me)
            if lead is None:
                notes.append(f"lead {raw} is not in this workspace")
                log.warning("%s: #%s lead %s is not in this workspace", self.agent.name, task.get("id", "")[:8], raw)
            elif lead.get("id") != self.agent_id and lead not in leads:
                leads.append(lead)
        return leads, notes

    def _pick_lead(self, task: dict) -> tuple[dict | None, str]:
        """(the lead to hand this task to now or None, why a nearer lead was passed
        over or none is left; '' = nothing to say). A task this agent
        already handed up today came back (a rule, a person, a lead's own hand-off):
        it stays, or the cards circle between the same agents. A lead that itself
        started the task ``daily_start_cap`` times today is skipped for the next one up."""
        today = now().date().isoformat()
        handed = self.store.mark(self.agent.name, task["id"], "handed_up")
        came_back = bool(handed and handed[0] == today)
        leads, notes = self._lead_chain(task)
        cap = self.cfg.daily_start_cap
        for lead in leads:
            name = str(lead.get("name") or "")
            runner_name = next((ag.name for ag in self.cfg.agents if ag.name.casefold() == name.casefold()), name)
            starts = self.store.starts_today(runner_name, task["id"]) if cap else 0
            if cap and starts >= cap:
                notes.append(f"{name} already started it {starts} times today")
                continue
            if came_back and not self._lead_has_room(lead, runner_name):
                # Back from a lead that has no free slot: keep it, or it circles
                # between two busy agents. A lead with room takes it again: left
                # with an agent past its own cap, the task would wait for tomorrow.
                notes.append(f"{name} has no free slot")
                continue
            if came_back:
                notes.append(f"it came back once today; {name} has a free slot")
            return lead, "; ".join(notes)
        if came_back:
            return None, "; ".join(["it was handed up once today already and came back"] + notes)
        return None, "; ".join(notes)

    def _lead_has_room(self, lead: dict, runner_name: str) -> bool:
        """A lead run by this runner with fewer active attempts than its slots. A lead
        this runner does not run has no visible capacity and counts as busy."""
        ours = next((ag for ag in self.cfg.agents if ag.name.casefold() == runner_name.casefold()), None)
        if ours is None:
            return False
        slots = ours.max_parallel if ours.max_parallel > 0 else max(1, int(lead.get("max_concurrent_tasks") or 1))
        return self.store.active_count(ours.name) < slots

    def _handed(self, task_id: str) -> None:
        self.store.mark(self.agent.name, task_id, "handed_up", now().date().isoformat())

    # ---------------------------------------------------- caps: back to the queue, restart on input
    def _cap_wait(self, task_id: str) -> dict | None:
        """The record a cap left for this task (kind, input fingerprint), None when it is not waiting."""
        mark = self.store.mark(self.agent.name, task_id, CAP_WAIT)
        if not mark or not mark[0]:
            return None
        try:
            rec = json.loads(mark[0])
        except ValueError:
            return None
        return rec if isinstance(rec, dict) else None

    def _cap_day_rolled(self, task: dict, rec: dict) -> bool:
        """An agent without a lead cannot hand a capped task up, and its own
        comment does not wake it, so the cap would hold for ever. A new UTC day lifts the hold."""
        if self.agent.lead:
            return False
        at = parse_time(rec.get("at") or "")
        if not at or at.date() >= now().date():
            return False
        key = (task["id"], now().date().isoformat())
        if key not in self._cap_day_logged:
            self._cap_day_logged.add(key)
            log.info("%s: #%s cap wake: no lead, new UTC day after %s; restarting", self.agent.name,
                     task["id"][:8], rec.get("kind") or "cap")
        return True

    def _input_fingerprint(self, task: dict) -> dict:
        return inputs.fingerprint(self.mesh, self.cats, self.agent_id, task)

    def _keep_handback_wait(self, a: Attempt, result: TurnResult) -> None:
        """A review session that moved the task back into the work statuses, still assigned to this
        agent, and ended with a WAIT: the review attempt ends here, but the wait is the work's next
        step. It is kept for the next start of the task, so a start cap there waits on it instead
        of on "new input" (measured: a reviewer's ``WAIT merge:`` after its own hand-back was lost,
        and the start cap held the task with nothing that could ever wake it)."""
        try:
            read = self._read_outcome(a, result, self._comments(a.task_id))
        except MeshError:
            return
        outcome, at = read.outcome, read.at
        if outcome is None or outcome.kind not in VCS_CAP_WAITS or not outcome.target:
            return
        wait = {"kind": outcome.kind, "target": outcome.target, "handle": outcome.handle,
                "line": outcome.line[:400], "until": outcome.until.isoformat() if outcome.until else "",
                "since": at, "started": iso(), "note": outcome.note}
        for key in ("ci_change", "mr_state"):
            if outcome.extra.get(key):
                wait[key] = outcome.extra[key]
        if outcome.kind == "merge":
            wait["merge"] = {**outcome.extra["merge"], "runs": 0}
        self.store.mark(self.agent.name, a.task_id, HANDBACK_WAIT, json.dumps({"attempt": a.id, "wait": wait}))
        log.info("%s: #%s review handed the task back with %s %s; kept for its next start",
                 self.agent.name, a.task8, outcome.kind, outcome.target)

    def _handback_wait(self, task_id: str) -> dict | None:
        mark = self.store.mark(self.agent.name, task_id, HANDBACK_WAIT)
        if not mark or not mark[0]:
            return None
        try:
            rec = json.loads(mark[0])
        except ValueError:
            return None
        wait = rec.get("wait") if isinstance(rec, dict) else None
        return wait if isinstance(wait, dict) and wait.get("kind") in VCS_CAP_WAITS and wait.get("target") else None

    def _declared_vcs_wait(self, a: Attempt | None, task_id: str = "") -> dict | None:
        """The pipeline / merge request / merge wait the capped attempt had just declared, or None.

        Only a wait saved by this very attempt counts (``cap_observation`` names it): the stored
        wait of an attempt whose last outcome was something else is an older declaration. A cap
        with no attempt (a start cap) takes the wait a review session handed the task back with,
        if no work attempt started since (``_keep_handback_wait``)."""
        if a is None:
            wait = self._handback_wait(task_id) if task_id else None
            return copy.deepcopy(wait) if wait else None
        mark = self.store.mark(self.agent.name, a.task_id, "cap_observation")
        cur = self.store.get(a.id)
        if not (mark and mark[0] == a.id and cur and cur.wait):
            return None
        wait = cur.wait
        if wait.get("kind") not in VCS_CAP_WAITS or not wait.get("target"):
            return None
        return copy.deepcopy(wait)

    def _merge_cap_event(self, wait: dict) -> str:
        """Event text for a declared ``merge`` wait of a capped task, '' while it cannot be told.

        The merge gate runs only from a waiting session, so nothing outside can move a merge request
        that is open at the reviewed head: that state is itself the reason to start (once, as an
        informed start). Merged, closed or a moved head are news as well. A read that fails is not."""
        target = str(wait.get("target") or "")
        sha = str((wait.get("merge") or {}).get("sha") or "")
        if "!" not in target:
            return ""
        try:
            mr = self.gitlab.get_mr(target)
        except Exception:                      # noqa: BLE001 - an unreadable MR is not news
            return ""
        state = mr.get("state") if isinstance(mr, dict) else None
        if state == "merged":
            return f"MR {target} merged"
        if state == "closed":
            return f"MR {target} was closed without merge"
        if state != "opened":
            return ""                          # locked (being merged now) or unreadable
        head = str(mr.get("sha") or "")
        if sha and head and head != sha:
            return f"MR {target}: the head moved to {head[:12]} (the wait was on {sha[:12]})"
        if head and (not sha or head == sha):
            return f"MR {target} is open at the reviewed head; only a waiting session runs the merge gate"
        return ""

    def _declared_wait_event(self, task: dict, wait: dict) -> str:
        """Event text when the declared pipeline / merge request wait is satisfied now, else ''.
        The same evaluator the wake of a waiting attempt uses, without comments (a comment is a
        separate input) and without any age re-check. A read that fails is not news."""
        if wait.get("kind") == "merge":
            return self._merge_cap_event(wait)
        check = copy.deepcopy(wait)
        check.update(started=iso(), rechecks=0)
        check.pop("ci_observation", None)
        check.pop("ci_action_observation", None)
        check.pop("errors", None)
        holder = SimpleNamespace(task_id=task["id"], task8=task["id"][:8])
        try:
            event = wake_check(self.mesh, self.cats, self.gitlab, task, check, self.agent_id, [], now(),
                               max_wait=dt.timedelta(days=36500), first_recheck=dt.timedelta(days=36500),
                               delivery_reader=lambda key: self._ci_delivered(task["id"], key),
                               allow_action_required=True, merge_gate=self.merge_enabled,
                               foreign_mr=lambda target, row: self._foreign_mr_card(holder, row, target))
        except MeshError:
            return ""
        # a failed read makes ``check`` report "cannot check the wait" after repeated errors: that is
        # a message about the observer, not the awaited event
        return "" if check.get("errors") else event

    def _cap_wake_reason(self, task: dict, rec: dict, current: dict) -> str:
        """Why the inputs of a capped task count as new, '' when they do not. Comments from others,
        closed dependencies and a new assignee always do. A change of a linked merge request or
        pipeline does only when it satisfies the wait the capped session had declared (an
        intermediate pipeline state or a restarted post-review stage does not); with no such wait
        any change of the links counts."""
        old = rec.get("fp")
        if not isinstance(old, dict):
            return "inputs changed"
        if current.get("comment") != old.get("comment"):
            return f"comment from someone else ({str(current.get('comment') or '')[:8]})"
        if current.get("blockers") != old.get("blockers"):
            return "a blocking dependency closed"
        if current.get("assignee") != old.get("assignee"):
            return "new assignee"
        wait = rec.get("wait")
        if isinstance(wait, dict) and wait.get("kind") == "merge" and self.gitlab is not None:
            # a merge wait is not advanced by a link change: the gate that would advance it runs
            # only from a waiting session (see ``_merge_cap_event``)
            event = self._declared_wait_event(task, wait)
            return f"declared wait satisfied: {event[:160]}" if event else ""
        if current.get("links") == old.get("links"):
            return ""
        if not isinstance(wait, dict):
            return "linked merge request or pipeline changed"
        if self.gitlab is None:                  # nothing can observe the declared wait: not satisfied
            return ""
        event = self._declared_wait_event(task, wait)
        if event:
            return f"declared wait satisfied: {event[:160]}"
        log.info("%s: #%s linked merge request or pipeline changed after a %s, but the declared wait "
                 "(%s %s) is not satisfied; still waiting", self.agent.name, task["id"][:8],
                 rec.get("kind") or "cap", wait.get("kind"), wait.get("target"))
        return ""

    def _inputs_changed(self, task: dict, rec: dict) -> bool:
        """New input since the cap. A read that fails is not news: the task stays where it is.
        The answer is kept for ``wake_poll_seconds`` so a long queue does not read every capped
        task on every tick."""
        tid = task["id"]
        from . import cap_rearm
        grant = cap_rearm.pending(self.store, self.agent.name, tid)
        if grant:
            self._cap_wake_reasons[tid] = "operator rearm " + grant["id"]
            return True
        got = self._input_checked.get(tid)
        mono = time.monotonic()
        if got and got[0] == rec.get("at") and mono - got[1] < self.cfg.wake_poll_seconds:
            return got[2]
        try:
            reason = self._cap_wake_reason(task, rec, self._input_fingerprint(task))
        except MeshError as e:
            log.info("%s: #%s inputs unreadable after a cap (%s); not started", self.agent.name, tid[:8], e.status)
            return False
        changed = bool(reason)
        if changed:
            self._cap_wake_reasons[tid] = reason
        self._input_checked[tid] = (rec.get("at"), mono, changed)
        return changed

    def _backoff_on_input(self, task: dict, until: float) -> None:
        """Set the failed-start backoff of ``task`` until ``until`` and let new input lift it.

        Only for a start that raised unexpectedly: nothing about it says the task itself is the
        problem, so what the task was waiting for arriving (a blocker closed, a linked merge request
        changed, a new assignee, a comment from someone else) is a reason to try again now. The
        fingerprint is taken once, here; if it cannot be read, the backoff simply runs its course.
        Backoffs whose cause new input does not touch never come through here: a refused checkout
        (another writer holds the task), a held workspace or authentication, a refused spawn, the
        daily start/turn budget and gate refusals."""
        tid = task["id"]
        self._task_backoff[tid] = until
        self._backoff_inputs.pop(tid, None)
        self._backoff_checked.pop(tid, None)
        try:
            self._backoff_inputs[tid] = (until, self._input_fingerprint(task))
        except MeshError as e:
            log.info("%s: #%s inputs unreadable at backoff (%s); it runs its course", self.agent.name,
                     tid[:8], e.status)

    def _backoff_lifted(self, task: dict) -> bool:
        """True when the task's running failed-start backoff was recorded with a fingerprint and the
        task has received new input since (and the backoff is then dropped). Read at most once per
        ``wake_poll_seconds`` per task; a read that fails is no news. A backoff without a record, or
        replaced by a later one, is never lifted here; a task with no backoff costs no read."""
        tid = task["id"]
        recorded = self._backoff_inputs.get(tid)
        if recorded is None:
            return False
        deadline = self._task_backoff.get(tid, 0)
        mono = time.monotonic()
        if recorded[0] != deadline or mono >= deadline:    # replaced by another backoff, or over
            self._backoff_inputs.pop(tid, None)
            self._backoff_checked.pop(tid, None)
            return False
        got = self._backoff_checked.get(tid)
        if got and got[0] == deadline and mono - got[1] < self.cfg.wake_poll_seconds:
            changed = got[2]
        else:
            try:
                changed = self._input_fingerprint(task) != recorded[1]
            except MeshError as e:
                log.info("%s: #%s inputs unreadable during a backoff (%s); still held", self.agent.name,
                         tid[:8], e.status)
                changed = False
            self._backoff_checked[tid] = (deadline, mono, changed)
        if changed:
            log.info("%s: #%s new input during a failed-start backoff; backoff lifted", self.agent.name, tid[:8])
            self._task_backoff.pop(tid, None)
            self._backoff_inputs.pop(tid, None)
            self._backoff_checked.pop(tid, None)
        return changed

    def _same_pool(self, other: AgentConfig) -> bool:
        """Another agent that can take this agent's work: the same ``pool`` name when either sets
        one; otherwise the same set of repositories under the same lead (same product, same team)."""
        mine = self.agent
        if mine.pool or other.pool:
            return bool(mine.pool) and mine.pool.casefold() == other.pool.casefold()
        repos = {r.name for r in mine.repos}
        return (bool(repos) and repos == {r.name for r in other.repos}
                and mine.lead.casefold() == other.lead.casefold())

    def _serving_lanes(self, agent_id: str) -> list | None:
        """The lanes of this process that are agent ``agent_id`` in this lane's workspace, or None when that
        cannot be told: no id, no lane list, this lane's workspace unread, the agent not run here at all,
        or a lane whose key was not read yet (it may be the one). One agent can have several lanes, one per
        workspace its keys open (``ops`` and ``ops-vc``); a lane name says nothing about the workspace,
        the ``me`` of its key does. An empty list: the agent is run here, only for other workspaces."""
        lanes, ws = self.lanes, str((self.me or {}).get("workspace_id") or "")
        if not agent_id or not lanes or not ws:
            return None
        theirs = [ar for ar in lanes if str((ar.me or {}).get("id") or "") == agent_id]
        if not theirs:
            return None
        here = [ar for ar in theirs if str(ar.me.get("workspace_id") or "") == ws]
        if not here and any(not (ar.me or {}).get("id") for ar in lanes):
            return None
        return here

    def _lanes_in_workspace(self) -> list[str]:
        """Names of the other lanes of this process in this lane's workspace (a hint for a refused ask)."""
        ws = str((self.me or {}).get("workspace_id") or "")
        return sorted({str((ar.me or {}).get("name") or ar.agent.name) for ar in (self.lanes or [])
                       if ar is not self and ws and str((ar.me or {}).get("workspace_id") or "") == ws})

    def _no_lane_reason(self) -> str:
        here = self._lanes_in_workspace()
        return (NO_LANE_HERE + " (its lanes serve other workspaces), so a request card would never be answered; "
                + ("agents answering in this workspace: " + ", ".join(here) if here
                   else "no other agent answers in this workspace")
                + "; a person is asked with ask_human")

    def _unavailable(self, name: str, agent_id: str = "") -> str:
        """Why the named agent cannot take or answer anything now ('' = it can): it has no lane of this
        runner in this lane's workspace (``agent_id`` given), it is not run by this runner, or it is paused
        (config ``paused`` or a pause token)."""
        serving = self._serving_lanes(agent_id)
        if serving is not None:
            if not serving:
                return self._no_lane_reason()
            if all(self._name_paused(ar.agent) for ar in serving):
                return "it is paused"
            return ""
        ours = next((ag for ag in self.cfg.agents if ag.name.casefold() == name.casefold()), None)
        if ours is None:
            return "it is not run by this runner"
        if self._name_paused(ours):
            return "it is paused"
        return ""

    def _free_peer(self, task: dict) -> tuple[AgentConfig, dict] | None:
        """A peer of this agent's pool that can start this task now: enabled, not paused, resolvable
        in the workspace, serving the task's project, with a free slot, not capped on this very task
        and not itself waiting for input on it. A task a cap already moved here today is not moved
        on again, or it circles."""
        today = now().date().isoformat()
        moved = self.store.mark(self.agent.name, task["id"], CAP_REASSIGNED)
        if moved and moved[0] == today:
            return None
        cap = self.cfg.daily_start_cap
        plain = dict(task, start_after=None, checked_out_by=None, checkout_expires=None, checkout_expires_at=None)
        for ag in self.cfg.agents:
            if ag.name == self.agent.name or not self._same_pool(ag) or self._unavailable(ag.name):
                continue
            if static_skip_reason(plain, ag.policy, now()):
                continue
            if cap and self.store.starts_today(ag.name, task["id"]) >= cap:
                continue
            if self._cap_wait_of(ag.name, task["id"]):
                continue
            try:
                found = self.effects._resolve_agent(ag.name, self.me)
            except MeshError:
                return None
            if found and found.get("id") != self.agent_id and self._lead_has_room(found, ag.name):
                return ag, found
        return None

    def _cap_wait_of(self, agent: str, task_id: str) -> bool:
        mark = self.store.mark(agent, task_id, CAP_WAIT)
        return bool(mark and mark[0])

    def _requeue_on_event(self, task: dict, kind: str, banner: str, why: str, a: Attempt | None = None,
                          fp: dict | None = None, keep_lane: bool = False) -> bool:
        """A cap put the task back in the queue. Same assignee, status todo,
        no ``start_after`` of the runner's own waits (taken back by compare-clear; one that will not clear
        is retried per tick and does not stop the requeue; anyone else's date stays), no backoff: it starts again when its inputs change (see inputs.py),
        or at once on a free peer of its pool for a fresh start. False when it could not be done safely
        (the inputs are unreadable, or the move to todo failed): nothing is marked or said, and the
        caller keeps the older behaviour."""
        tid = task["id"]
        try:
            fp = fp if fp is not None else self._input_fingerprint(task)
        except MeshError as e:
            log.warning("%s: #%s %s: inputs unreadable (%s); using the hand-up path", self.agent.name, tid[:8],
                        kind, e.status)
            return False
        # Status first, while the task is still ours: a failure here changes nothing that matters and
        # the caller takes the hand-up path. A start_after that will not clear is not such a failure:
        # compare-clear is retried per tick and the task is requeued meanwhile.
        if not self._back_to_todo(task):
            log.warning("%s: #%s %s: could not move it to todo; using the hand-up path",
                        self.agent.name, tid[:8], kind)
            return False
        peer = None if keep_lane else self._free_peer(task)
        moved_to = ""
        if peer:
            try:
                self.mesh.assign(tid, peer[1]["id"])
            except MeshError as e:                  # a pinned task refuses: it stays and waits for input
                log.info("%s: #%s %s: reassignment refused (%s)", self.agent.name, tid[:8], kind, e.status)
            else:
                moved_to = peer[0].name
                self.store.mark(peer[0].name, tid, CAP_REASSIGNED, now().date().isoformat())
        self._task_backoff.pop(tid, None)
        self._budget_backoff.pop(tid, None)
        record = {"kind": kind, "fp": fp, "at": iso()}
        declared = self._declared_vcs_wait(a, tid)
        if declared:
            record["wait"] = declared
        self.store.mark(self.agent.name, tid, HANDBACK_WAIT, "")
        self.store.mark(self.agent.name, tid, CAP_WAIT, "" if moved_to else json.dumps(record))
        self._input_checked.pop(tid, None)
        note = f"cap: requeued ({kind})" + (f"; reassigned to {moved_to}" if moved_to else "")
        if a is not None:
            self._finish(a, "completed", note)
        else:                                       # no attempt: a row of its own for the audit
            try:
                row = self.store.create(self.agent.name, tid, self.agent.harness, task.get("title", ""))
            except sqlite3.IntegrityError:
                row = None
            if row is not None:
                self.life.to_completed(row, note=note)
                self.emit("completed", row, note=note)
        self.emit("cap", a, cap=kind, requeued=True, reassigned_to=moved_to, **({} if a else {"task": tid}))
        if moved_to:
            text = (f"{banner}: {why}. Back in the queue and reassigned to {moved_to} for a fresh start; "
                    f"{self.agent.name} no longer holds it.")
        else:
            text = (f"{banner}: {why}. Back in the queue (todo), still assigned to {self.agent.name}. It starts "
                    "again when something new reaches it: a comment from someone else, a change to a linked "
                    "merge request or its pipeline, a closed dependency or a new assignee. Nothing restarts it "
                    "on a timer.")
        self._comment(tid, text, key=(f"requeue|{kind}|{a.id}|{a.turns}" if a is not None else f"requeue|{kind}|{now().strftime('%Y-%m-%d')}"))
        log.info("%s: #%s %s: requeued%s", self.agent.name, tid[:8], kind,
                 f", reassigned to {moved_to}" if moved_to else ", waits for new input")
        return True

    def _back_to_todo(self, task: dict) -> bool:
        """Status todo, and a start_after a wait of this runner set taken back. False only when the move
        to todo failed. Only the runner's own dates go (``Effects.runner_schedule_of``: the instant and the
        receipt its waits' writes got): another agent's, a person's, one set again for the same moment
        or any other date stays and holds the card until it passes. An own date that could not be cleared (a card that changed twice, Mesh
        unreachable) is not a reason to hand the task up: the clear is kept and retried per tick
        (``Effects.clear_start_after``) and the task waits in todo, held by that date if it stays."""
        tid = task["id"]
        try:
            if self.cats.category(task) != "todo":
                if not self._guarded_todo(tid, task, self.agent_id, tid[:8]):
                    return False
        except MeshError as e:
            log.warning("%s: requeue #%s: %s", self.agent.name, tid[:8], e)
            return False
        current = task.get("start_after")
        own = self.effects.runner_schedule_of(tid, task)
        if own:
            outcome = self.effects.clear_start_after(tid, *own)
            if outcome not in ("cleared", "gone"):
                log.info("%s: requeue #%s: start_after not cleared yet (%s); the task stays in the queue",
                         self.agent.name, tid[:8], outcome)
        elif current:
            log.info("%s: requeue #%s: start_after %s was not set by a wait of this runner; left alone",
                     self.agent.name, tid[:8], current)
        return True

    def _keep_until_tomorrow(self, task_id: str, text: str, kind: str = "start cap") -> None:
        """No one to hand it to: no start before the next UTC day, said once a day per
        kind of hand-off (a turn cap after a start cap still gets its own banner)."""
        midnight = (now() + dt.timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
        self._task_backoff[task_id] = time.monotonic() + (midnight - now()).total_seconds()
        if kind == "turn budget":
            self._budget_backoff[task_id] = self._task_backoff[task_id]
        else:
            self._budget_backoff.pop(task_id, None)
        key = "start_cap" if kind == "start cap" else "kept:" + kind.replace(" ", "_")
        told = self.store.mark(self.agent.name, task_id, key)
        today = now().date().isoformat()
        if not (told and told[0] == today):
            self.store.mark(self.agent.name, task_id, key, today)
            self._comment(task_id, text + (" Not started again before tomorrow (UTC) unless someone writes here or "
                                           "takes it over." if kind == "turn budget" else
                                           " Not started again before tomorrow (UTC) unless someone takes it over."), key=f"keep-until-tomorrow|{kind}|{now().strftime('%Y-%m-%d')}")

    def _budget_spent(self, a: Attempt) -> bool:
        used = self.store.outcomes_today(self.agent.name, a.task_id)
        idle = self.store.idle_waits_today(self.agent.name, a.task_id)
        return (used.get("next", 0) > self.cfg.daily_next_budget
                or idle > self.cfg.daily_wait_budget
                or used.get("step", 0) > self.cfg.daily_step_budget)

    def _work_digest(self, a: Attempt) -> str:
        """HEAD and uncommitted diff of the attempt's leased worktrees ('' = none or unreadable).
        Equal digests at turn start and end mean the turn left no work behind."""
        parts = []
        for path in sorted(a.workspaces or []):
            try:
                head = git(Path(path), "rev-parse", "HEAD", timeout=20)
                diff = git(Path(path), "diff", "HEAD", timeout=20) + "\0" + \
                    git(Path(path), "status", "--porcelain", "-uall", timeout=20)   # untracked files too
            except (WorkspaceError, OSError, subprocess.SubprocessError):
                return ""
            parts.append(f"{path}:{head}:{hashlib.sha1(diff.encode(errors='surrogateescape')).hexdigest()}")
        return hashlib.sha1("\n".join(parts).encode()).hexdigest() if parts else ""

    def _over_budget(self, a: Attempt, task: dict, idle_exempt: bool = False) -> bool:
        """Per task and UTC day: N NEXT, S steps, M idle waits since verified CI progress.
        CI progress does not forgive NEXT/steps, and ordinary met waits do not reset idle waits.
        Past a cap the task goes to the lead (or is released with a note).
        ``idle_exempt``: the idle-wait budget does not stop this declaration (an accepted
        ``merge`` wait); NEXT and step budgets still do."""
        used = self.store.outcomes_today(self.agent.name, a.task_id)
        idle = self.store.idle_waits_today(self.agent.name, a.task_id)
        if (used.get("next", 0) <= self.cfg.daily_next_budget
                and (idle_exempt or idle <= self.cfg.daily_wait_budget)
                and used.get("step", 0) <= self.cfg.daily_step_budget):
            return False
        why = (f"{used.get('next', 0)} NEXT, {used.get('wait', 0)} waits and {used.get('step', 0)} "
               f"steps today on this task; {idle} idle waits since the last verified CI step")
        self._hand_up(a, task, "🔁 TURN CAP", why, "turn budget")
        return True

    def _own_turn_comments(self, a: Attempt, comments: list[dict]) -> list[str]:
        """What the agent itself wrote on the card during this turn, one text per comment, runner
        notes left out. Judged by Mesh's clock, like ``_read_outcome``."""
        started = parse_time(a.turn_started_at)
        if started is None:
            return []
        texts = []
        for c in comments:
            author = c.get("author_id") or (c.get("author") or {}).get("id")
            body = c.get("body") or ""
            at = parse_time(c.get("created_at"))
            if author != self.agent_id or body.startswith("[runner") or at is None or at <= started:
                continue
            text = body.strip()
            if text:
                texts.append(text)
        return texts

    @staticmethod
    def _comment_gist(text: str) -> str:
        """A comment with what changes between two status reports taken out: lowercase, no URL query
        strings, dates, times, hex ids / shas (7+ hex characters) or numbers, punctuation and
        whitespace collapsed. "still waiting for pipeline 21234 (checked 14:05)" and the same line
        an hour later have the same gist."""
        t = text.lower()
        for pattern, repl in LOOP_COMMENT_NOISE:
            t = pattern.sub(repl, t)
        return re.sub(r"[\W_]+", " ", t).strip()

    @staticmethod
    def _loop_signature(outcome: Outcome) -> str:
        """Which wait the agent declared. A time wait is told apart by its reason, not its clock
        (every time wait ends at a different moment); a question by its text."""
        parts = [outcome.kind, outcome.target or "", outcome.handle or ""]
        if outcome.kind in ("time", "blocking", "decision"):
            parts.append((outcome.note or "").strip())
        for key in ("ci_change", "merge", "mr_state"):
            if outcome.extra.get(key):
                parts.append(json.dumps(outcome.extra[key], sort_keys=True, default=str))
        return "|".join(parts)

    def _loop_guard(self, a: Attempt, task: dict | None, outcome: Outcome, comments: list[dict],
                    end_digest: str, bounced: bool = False) -> bool:
        """Catch a loop by repetition without progress (``loop_streak_limit``); True = handed up.

        Called once per settled turn with a readable outcome: with ``bounced`` where the runner is
        about to send the declaration back, otherwise where it accepts it. The turn extends,
        resets or leaves alone the task's streak (a store mark, so it survives attempts and
        restarts).

        Progress resets it: a comment of the agent's own that is news (at least ``LOOP_COMMENT_MIN``
        characters once ``_comment_gist`` has taken the numbers, times and ids out, and a gist not
        seen among its comments in this window), the worktree moved (HEAD or diff; unreadable counts
        as moved), the card changed status, the wake was a met event (a pipeline finished, a card
        closed), or the agent declared a wait it has not declared in this window (the first wait is
        new). The worktree, status and met signals clear the window: what was declared and said
        before is forgotten (the previous wait is kept apart, only to tell a standing wait kept
        after a wake from a new one). A new wait or comment only resets the count and joins the window,
        so alternating between waits A and B, or between two comments, is still a repeat.

        No progress extends it: a NEXT; a wait the runner sent back and the agent declared again;
        a wait declared again that is not the previous one but is in the window (ping-pong); the
        same wait declared again, and accepted, in a turn the agent started itself with NEXT.

        Neutral (the streak stays as it is): an accepted wait declared again after a wake that was
        not the agent's own NEXT, a runner re-check above all. A standing wait that is checked
        and kept is not an agent loop; how often it is woken is the wake policy's concern."""
        limit = self.cfg.loop_streak_limit
        if limit <= 0:
            return False
        agent, tid = self.agent.name, a.task_id
        got = self.store.mark(agent, tid, LOOP_STREAK)
        try:
            state = json.loads(got[0]) if got and got[0] else {}
        except ValueError:
            state = {}
        if not isinstance(state, dict):
            state = {}
        gists = [self._comment_gist(t) for t in self._own_turn_comments(a, comments)]
        seen_gists = list(state.get("cmts") or [])
        news = False
        for g in dict.fromkeys(gists):                  # a comment is news once per window
            hashed = hashlib.sha1(g.encode()).hexdigest()[:16]
            if len(g) >= LOOP_COMMENT_MIN and hashed not in seen_gists:
                news = True
            if g:
                seen_gists.append(hashed)
        before = (self.store.mark(agent, tid, "turn_work") or ("",))[0]
        if not a.workspaces:
            moved = False                       # no worktree: this signal does not exist
        else:
            moved = not before or not end_digest or before != end_digest    # unreadable: cannot show it idle
        status = str((task or {}).get("status_id") or "")
        met = self.store.mark(agent, tid, "met_wake")
        met_at = met[1] if met and met[0] == a.id else ""
        previous = state.get("sig", "")
        signature = previous if outcome.kind == "next" else self._loop_signature(outcome)
        own_next = state.get("last") == "next"          # this turn began with the agent's own NEXT
        window = list(state.get("seen") or [])
        fresh = ""                                       # progress that starts a new window
        if moved:
            fresh = "worktree changed"
        elif status and state.get("st") and status != state["st"]:
            fresh = "status changed"
        elif met_at and met_at != state.get("met", ""):
            fresh = "woken by a met event"
        if fresh:
            window = []                                  # progress clears the window completely
            seen_gists = [hashlib.sha1(g.encode()).hexdigest()[:16] for g in dict.fromkeys(gists) if g]
        streak = list(state.get("log") or [])
        is_wait = outcome.kind != "next"
        same_as_previous = is_wait and signature == previous
        in_window = is_wait and signature in window
        what = outcome.kind + (f":{outcome.target or '@' + outcome.handle}" if is_wait
                               and (outcome.target or outcome.handle) else "")
        if fresh or news:
            streak = []
        elif not is_wait:
            streak.append("NEXT, nothing changed, no new comment")
        elif not (same_as_previous or in_window):
            streak = []                          # a wait not declared in this window is a move
        elif bounced:
            streak.append(f"{what} sent back by the runner and declared again")
        elif in_window and own_next and same_as_previous:
            streak.append(f"{what} declared again in a turn started by its own NEXT, nothing changed")
        elif in_window and not same_as_previous:
            streak.append(f"{what} declared again after other waits, nothing changed (alternating)")
        # else: the standing wait, accepted, declared again after a wake (a re-check included): neutral
        if is_wait and signature not in window:
            window.append(signature)
        new = {"log": streak[-max(limit, 1):], "sig": signature, "seen": window[-LOOP_WINDOW:],
               "cmts": seen_gists[-LOOP_WINDOW:],
               "st": status or state.get("st", ""), "met": met_at or state.get("met", ""),
               "last": "next" if outcome.kind == "next" else "wait"}
        if len(streak) < limit:
            self.store.mark(agent, tid, LOOP_STREAK, json.dumps(new))
            return False
        why = (f"{len(streak)} turns in a row without progress (nothing changed in the worktree, no new "
               f"comment from {agent}, no new wait): " +
               "; ".join(f"{i}. {line}" for i, line in enumerate(streak[-limit:], 1)))
        self.store.mark(agent, tid, LOOP_STREAK, "")        # a fresh start begins a fresh streak
        self.store.event(a.id, "loop", why)
        log.info("%s: #%s loop: %s", agent, a.task8, why)
        self._hand_up(a, task, "🔁 LOOP", why, "loop")
        return True

    # The overheated session the next launch must not resume (durable across Runner restarts).
    CONTEXT_ROTATE_MARK = "context_rotate"

    def _context_rotate_limit(self, harness: str) -> int:
        if harness == "agy":
            return self.cfg.agy_context_rotate_tokens
        return self.cfg.context_rotate_tokens if harness in ("claude", "codex") else 0

    def _note_context_overheat(self, a: Attempt, result: TurnResult) -> None:
        """One model call of this turn reached its context limit (``TurnResult.peak_context``, not the sum). The
        session is marked for rotation and a ``context_overheat`` event is written to runner.sqlite; the
        next launch of the card starts a fresh session instead of resuming it (``_spawn``)."""
        limit = self._context_rotate_limit(a.harness)
        if not limit or not result.session_id or result.peak_context < limit:
            return
        over = {"turn": a.turns, "peak": result.peak_context, "limit": limit, "session": result.session_id}
        log.info("%s: #%s turn %s: one call carried %s tokens of context (limit %s); session %s rotates",
                 self.agent.name, a.task8, a.turns, result.peak_context, limit, result.session_id[:8])
        self.store.event(a.id, "context_overheat", json.dumps(over))
        self.store.mark(self.agent.name, a.task_id, self.CONTEXT_ROTATE_MARK, json.dumps(over))

    def _context_overheated(self, a: Attempt) -> dict:
        """The overheat note of the session this launch is about to resume; {} when there is none, the
        mark names another session, or the control is off (0 turns a pending rotation off too)."""
        if not self._context_rotate_limit(a.harness) or not a.session_id:
            return {}
        got = self.store.mark(self.agent.name, a.task_id, self.CONTEXT_ROTATE_MARK)
        try:
            over = json.loads(got[0]) if got and got[0] else {}
        except ValueError:
            return {}
        return over if isinstance(over, dict) and over.get("session") == a.session_id else {}

    def _over_compaction_cap(self, a: Attempt, task: dict | None, new: int) -> bool:
        """Count the attempt's context compactions; past the cap the task goes up: a
        session compacted that often has lost its own thread of work."""
        got = self.store.mark(self.agent.name, a.task_id, "compactions")
        prev = int(got[0].split(":")[1]) if got and got[0].startswith(a.id + ":") else 0
        total = prev + new
        self.store.mark(self.agent.name, a.task_id, "compactions", f"{a.id}:{total}")
        if not self.cfg.max_compactions or total < self.cfg.max_compactions:
            return False
        self._hand_up(a, task, "🗜 COMPACTION CAP", f"{total} context compactions in one session on this task",
                      "compaction cap")
        return True

    def _start_cap_stale(self, task: dict) -> bool:
        """The tick's snapshot of the task may be minutes old: a first hand-off has already moved
        it to the lead, who holds it now. Acting on the snapshot would hand it up a second time
        (a second banner, a second reassign). Re-read it; a task that is no longer this agent's,
        or is checked out by another writer, is left alone. Only a fresh read that positively shows
        this agent as the assignee lets the hand-off proceed."""
        try:
            fresh = self.mesh.task(task["id"])
        except MeshError as e:
            # cannot tell: acting on the stale snapshot is the double hand-off this guards
            # against; the caller does not start the task either, so the next tick retries
            log.warning("%s: #%s start cap deferred: task not readable (%s)",
                        self.agent.name, task["id"][:8], e)
            return True
        mine = fresh.get("assignee_id") == self.agent_id     # a missing assignee is not ours
        other = fresh.get("checked_out_by") not in (None, "", self.agent_id)
        if mine and not other:
            return False
        log.info("%s: #%s start cap skipped: task already moved on (assignee %s, checked out by %s)",
                 self.agent.name, task["id"][:8], (fresh.get("assignee_id") or "-")[:8],
                 (fresh.get("checked_out_by") or "-")[:8])
        return True

    def _start_news(self, task: dict) -> str:
        """What reached the task since this agent's last working session on it, in words ('' =
        nothing). A start that such an event woke is not a restart of a loop: it does not count toward
        ``daily_start_cap`` (``informed_start``), and a START CAP taken now would store a fingerprint
        that already contains the event, so the task would wait for input that has arrived. Events:
        a comment from someone else; a linked merge request merged or closed, a pipeline finished, a
        link added; a blocker closed; and, when the session ended parked on a card or a human gate, that
        card closed or that gate lifted. Restarts after a crash, a failed turn, a cooldown or a turn
        cap have none of these. A read that fails is not news."""
        tid = task["id"]
        last = self.store.last_work_session(self.agent.name, tid)
        if last is None:
            return ""
        since, wait, note = last
        parked = bool(wait) and note.startswith(LEFT_WHILE_IDLE)
        if parked:
            # the attempt is closed when the runner notices the card left the agent, long after the
            # session itself stopped: the wait's own start is where the session ended
            declared = parse_time(wait.get("since"))
            if declared is not None and declared < since:
                since = declared
        try:
            comments = self.mesh.comments(tid)
        except MeshError:
            comments = []
        if any(is_foreign(c, self.agent_id) and (parse_time(c.get("created_at")) or since) > since
               for c in comments):
            return "a comment arrived after the last session"
        try:
            event = vcs_event(self.mesh.vcs_links(tid), since, SELF_ECHO)
        except MeshError:
            event = ""
        if event:
            return f"{event} since the last session"
        event = self._blocker_closed_since(tid, since)
        if event:
            return f"{event} since the last session"
        if parked and wait.get("kind") == "card" and wait.get("target") and not wait.get("settled"):
            pin = str(wait.get("target_id") or "")
            waited = None
            try:
                if pin:
                    # the pin fixes identity: read that card by its full id (this grant, then the
                    # other readers of this process); the short ref is never consulted again
                    waited = _read_pinned(self.mesh, pin)
                else:
                    short = str(wait["target"])
                    by_short = lambda r: r.mesh.task_by_short(short)       # noqa: E731
                    try:
                        waited = self.mesh.task_by_short(short)
                    except MeshError as e:
                        if e.status != 403:
                            raise
                        waited = None
                        denied = True
                    else:
                        denied = False
                    if denied:             # another workspace: a reader of this process with a grant
                        waited = _read_unique_elsewhere(f"s:{short}", self.mesh, by_short)
                    elif isinstance(waited, dict):
                        own_id = str(waited.get("task", waited).get("id") or "")
                        if own_id:             # the short ref must not collide across tenants
                            waited = (None if _read_unique_elsewhere(f"s:{short}", self.mesh, by_short,
                                                                     known_id=own_id) is AMBIGUOUS else waited)
                    if waited is AMBIGUOUS:
                        waited = None
            except MeshError:
                waited = None
            if isinstance(waited, dict):
                waited = waited.get("task", waited)
            if isinstance(waited, dict) and waited:
                cat = self.cats.category(waited)
                closed = parse_time(waited.get("completed_at") or waited.get("updated_at"))
                if cat in CLOSED and closed is not None and closed > since:
                    return f"task #{wait['target']} is {cat} since the last session"
        elif parked and wait.get("kind") == "blocking" and not task.get("human_gate"):
            return "the human gate was lifted since the last session"
        return ""

    def _blocker_closed_since(self, tid: str, since: dt.datetime) -> str:
        """A ``blocks`` dependency of the task closed after ``since`` ('' = none; an unreadable one is not news)."""
        try:
            rows = self.mesh.dependencies(tid)
            if isinstance(rows, dict):
                rows = rows["outgoing"] if "outgoing" in rows else rows.get("dependencies") or rows.get("items") or []
            for dep in rows or []:
                bid = dep.get("depends_on_task_id")
                if (dep.get("dependency_type") or "blocks").lower() != "blocks" or not bid:
                    continue
                blocker = self.mesh.task(bid)
                blocker = blocker.get("task", blocker) if isinstance(blocker, dict) else {}
                cat = self.cats.category(blocker)
                closed = parse_time(blocker.get("completed_at") or blocker.get("updated_at"))
                if cat in CLOSED and closed is not None and closed > since:
                    return f"blocker #{bid[:8]} is {cat}"
        except MeshError:
            pass
        return ""

    def _fingerprint_or_none(self, task: dict) -> dict | None:
        try:
            return self._input_fingerprint(task)
        except MeshError:
            return None

    def _start_cap(self, task: dict, cap: int, fp: dict | None = None) -> None:
        """This agent was given this task ``cap`` times today: the task goes to the lead
        instead of another start (a hand-off loop between agents, or a task the agent
        cannot finish). Without a lead it waits for tomorrow."""
        if self._start_cap_stale(task):
            return
        why = f"{self.agent.name} started this task {cap} times today"
        if self._requeue_on_event(task, "start cap", "🔁 START CAP", why, fp=fp):
            return
        lead, why_not = self._pick_lead(task)
        tid = task["id"]
        if why_not:
            why += f"; {why_not}"
        if lead:
            try:
                self.mesh.assign(tid, lead["id"])
            except MeshError as e:
                log.warning("%s: start cap #%s: hand-off refused: %s", self.agent.name, tid[:8], e)
                why += f"; hand-off to {lead.get('name')} refused ({e.status})"
            else:
                try:
                    todo = next((s["id"] for s in self.mesh.statuses(task["project_id"])
                                 if s.get("category") == "todo"), None)
                    if todo and self.cats.category(task) != "todo":
                        self.mesh.move(tid, todo)
                except MeshError as e:
                    log.warning("%s: start cap #%s: move: %s", self.agent.name, tid[:8], e)
                self._handed(tid)
                self._comment(tid, f"🔁 START CAP: {why}. Handed to {lead.get('name')} to decide how to "
                                   "unblock it.", key=f"start-cap|{now().strftime('%Y-%m-%d')}")
                log.info("%s: #%s start cap: routed to %s", self.agent.name, tid[:8], lead.get("name"))
                return
        log.info("%s: #%s start cap: kept until tomorrow: %s", self.agent.name, tid[:8], why)
        self._keep_until_tomorrow(tid, f"🔁 START CAP: {why}.")

    def _cap_at_resume(self, a: Attempt) -> bool:
        """The turn cap of a work attempt is applied when it is about to resume (``_turn_cap``), not
        when the capped turn settles: the turn's own outcome is then read and recorded first (a WAIT
        waits, a NEXT counts as progress) instead of being lost to the cap. Any other attempt (a
        review) is capped at settle, before the outcome is read."""
        return a.mode == "work"

    def _turn_cap(self, a: Attempt, task: dict | None) -> None:
        """The attempt used ``max_turns`` turns (called from ``_resume_one``, after the capped turn's
        outcome was recorded). An attempt that still made progress (>= ``turn_cap_progress_min`` step/next among its last
        ``TURN_CAP_WINDOW`` declared outcomes) ends as completed and stays with the same agent, whose
        next start is a fresh session; the restart is a start, so ``daily_start_cap`` bounds the loop
        (and is required for it). No recent progress, no start cap or a spent one: the task goes up as
        before (RUNNER GAVE UP)."""
        why = f"stopped after {a.turns} turns on this task"
        verdict = ""
        if task:
            recent = self.store.recent_outcomes(a.id, TURN_CAP_WINDOW)
            progress = sum(1 for k in recent if k in ("step", "next"))
            cap = self.cfg.daily_start_cap
            starts = self.store.starts_today(a.agent, a.task_id)
            if progress < self.cfg.turn_cap_progress_min:
                verdict = f"no recent progress ({progress} step/next of the last {len(recent)} outcomes)"
            elif not cap:
                verdict = "daily_start_cap is off, so a restart would not be bounded"
            elif starts >= cap:
                verdict = f"start cap reached ({starts} starts today)"
            else:
                note = (f"turn cap: continued in a fresh session ({progress} step/next of the last "
                        f"{len(recent)} outcomes after {a.turns} turns)")
                log.info("%s: #%s %s", self.agent.name, a.task8, note)
                self.store.event(a.id, "turn_cap", "continued: " + note)
                self.emit("cap", a, cap="turn cap", continued=True, progress=progress, window=len(recent))
                # before the release: the next start of the card leases these paths again, a slot held
                # for uncommitted changes included (``_turn_cap_carry``)
                self.store.mark(self.agent.name, a.task_id, self.TURN_CAP_CARRY, json.dumps(
                    {"attempt": a.id, "workspaces": list(a.workspaces), "source": "turn_cap"}))
                self._finish(a, "completed", note)
                return
            why += f"; not continued: {verdict}"
            log.info("%s: #%s turn cap: handing up: %s", self.agent.name, a.task8, verdict)
        self.store.event(a.id, "turn_cap", "handed up" + (f": {verdict}" if verdict else ""))
        self._give_up(a, task, why)

    def _correction_hold(self, a: Attempt, task: dict | None, why: str) -> None:
        """A broken wait contract needs new input, not a cooldown or daily-budget retry.

        Persist the hold in the failed attempt so a runner restart cannot lose it. A foreign
        correction comment or an explicit own NEXT releases selection; neither elapsed
        time nor our notice does.
        """
        self._to_todo(a, task)
        self._finish(a, "failed", "wait correction required: " + why)
        self._comment(a.task_id, "⚠️ WAIT CORRECTION REQUIRED: " + why
                      + f". Repair owner: @{self.agent.lead or self.agent.name}; replace the malformed wait with the event "
                      + "or cited external timestamp above, then have another author post a correction, or explicitly "
                      + "call `continue_next note=<what was corrected>` from this Mesh identity. No retry timer was created.", key=f"correction-hold|{a.id}|{a.turns}")

    def _give_up(self, a: Attempt, task: dict | None, why: str, refeed: bool = False) -> None:
        """The runner cannot carry this task further. It must not stay in the
        agent's working status looking taken: it goes to the lead, or back to todo. ``refeed``: with
        nobody above, start it again once a day in a fresh session (``_refeed_gave_up``)."""
        self._hand_up(a, task, "⚠️ RUNNER GAVE UP", why, "gave up", refeed=refeed)

    def _hand_up(self, a: Attempt, task: dict | None, banner: str, why: str, short: str,
                 refeed: bool = False) -> None:
        if (task and short != "gave up" and a.mode == "work"
                and self._requeue_on_event(task, short, banner, why, a)):
            return                          # a cap is work stuck, not mechanics broken: no hand-up
        lead, why_not = self._pick_lead(task) if task else (None, "")
        if why_not:
            why += f"; {why_not}"
        if why_not and not lead and short != "loop":
            # a lead exists but cannot take it now (it came back, the leads are capped, the
            # lead is in another workspace): the agent keeps it, in todo, until tomorrow
            # (a loop is not held to a clock: it falls through to the hold on a new comment)
            self._to_todo(a, task)
            self._finish(a, "failed", f"{short}: {why}")
            log.info("%s: #%s %s: kept until tomorrow: %s", self.agent.name, a.task8, short, why)
            self._keep_until_tomorrow(a.task_id, f"{banner}: {why}.", short)
            return
        if lead:
            try:
                self.mesh.assign(a.task_id, lead["id"])          # first: a pinned task refuses here
            except MeshError as e:
                self._finish(a, "failed", f"{short}: {why}; hand-off refused: {e}")
                self._comment(a.task_id, f"{banner}: {why}. Could not hand it to {lead.get('name')} "
                                         f"({e.status}); released until someone writes here.", key=f"hand-up|{a.id}|{a.turns}")
                return
            self._handed(a.task_id)
            self._to_todo(a, task, always=True, expect_assignee=lead["id"])
            self._comment(a.task_id, f"{banner}: {why}. Handed to {lead.get('name')} to decide how to unblock it.", key=f"hand-up|{a.id}|{a.turns}")
            self._finish(a, "completed", f"routed to lead {lead.get('name')}: {why}")
            return
        # no one above: this agent ends its escalation chain (no lead, or the project's lead is
        # itself). Nobody else is due to write on the card, so a give-up that would wait for a comment
        # starts again once a day in a fresh session instead.
        if refeed and task and a.mode == "work" and self._refeed_gave_up(a, task, banner, why):
            return
        # the agent keeps it, but in todo, so the board does not show work nobody does; it starts
        # again when someone writes on the task (a turn budget or a re-fed give-up also the next UTC day)
        self._to_todo(a, task)
        self._finish(a, "failed", f"{short}: {why}")
        self._comment(a.task_id, f"{banner}: {why}; no lead to hand it to. Back in todo"
                                 + (" until tomorrow (UTC) or until someone writes here."
                                    if short == "turn budget" or refeed else " until someone writes here."),
                      key=f"hand-up|{a.id}|{a.turns}")

    def _refeed_gave_up(self, a: Attempt, task: dict, banner: str, why: str) -> bool:
        """RUNNER GAVE UP on a card of an agent with nobody above it (the chain lane -> lead -> ... ->
        ops ends at ops): the card goes back to todo with the same assignee and starts again at
        once in a fresh session, whose first prompt says the previous one gave up. Once per card and
        UTC day (and inside ``daily_start_cap``): a second give-up the same day waits in todo for a
        comment or the next UTC day. A run of missing outcomes starts over for the fresh session, so
        its first miss is corrected like any other. False (nothing done) when it was already re-fed
        today or the card could not be moved to todo."""
        today = now().date().isoformat()
        done = self.store.mark(self.agent.name, a.task_id, GAVE_UP_REFED)
        if done and done[0] == today:
            return False
        if not self._back_to_todo(task):
            log.warning("%s: #%s gave up: could not move it to todo; not started again", self.agent.name, a.task8)
            return False
        self.store.mark(self.agent.name, a.task_id, GAVE_UP_REFED, today)
        self.store.mark(self.agent.name, a.task_id, CAP_WAIT, "")
        self._task_backoff.pop(a.task_id, None)
        self._budget_backoff.pop(a.task_id, None)
        self.store.event(a.id, "gave_up_refed", why[:200])
        self.store.event(a.id, "no_outcome_reset", "gave up: started again in a fresh session")
        self._finish(a, "completed", f"{GAVE_UP_REFED_NOTE}: {why}")
        self.emit("gave_up_refed", a, why=why[:200])
        log.info("%s: #%s gave up with no lead: started again in a fresh session", self.agent.name, a.task8)
        self._comment(a.task_id, f"{banner}: {why}; no lead to hand it to, so it starts again once in a fresh "
                                 f"session, still assigned to {self.agent.name}. If that session gives up too, "
                                 "the card waits in todo until someone writes here or the next UTC day.",
                      key=f"hand-up|{a.id}|{a.turns}")
        return True

    def _to_todo(self, a: Attempt, task: dict | None, always: bool = False, expect_assignee: str = "") -> None:
        """Back to todo only a card this attempt still holds in the stage the runner put it in.
        ``always`` no longer skips that check: a hand-up must not undo a stage or owner someone
        else set while the old attempt was ending."""
        if not task:
            return
        if not always and self.cats.category(task) != "in_progress":
            return
        self._guarded_todo(a.task_id, task, expect_assignee or self.agent_id, a.task8)

    def _guarded_todo(self, tid: str, snapshot: dict, assignee: str, label: str) -> bool:
        """Move to todo after re-reading the card now. The snapshot is from the start of the attempt;
        a person or another agent may have changed stage/owner since. Skipped (False) unless the fresh
        card is still in the stage the snapshot had or the project's default working stage, in an
        in_progress category, assigned to ``assignee``. The move itself carries
        expected_version/expected_status_id, so the server refuses (409) if the card changed after
        this read."""
        try:
            fresh = self.mesh.task(tid)
            if (fresh.get("assignee_id") or (fresh.get("assignee") or {}).get("id")) != assignee:
                log.info("%s: #%s todo skipped: owner changed", self.agent.name, label)
                return False
            if self.cats.category(fresh) == "todo":
                return True                          # already where we wanted it
            if self.cats.category(fresh) != "in_progress":
                log.info("%s: #%s todo skipped: stage moved on (%s)", self.agent.name, label,
                         self.cats.category(fresh))
                return False
            statuses = self.mesh.statuses(snapshot["project_id"])
            working = next((s["id"] for s in statuses if s.get("category") == "in_progress"), None)
            if fresh.get("status_id") not in {snapshot.get("status_id"), working}:
                log.info("%s: #%s todo skipped: business stage changed", self.agent.name, label)
                return False
            todo = next((s["id"] for s in statuses if s.get("category") == "todo"), None)
            if not todo:
                return False
            version = fresh.get("version")
            if version is None or not fresh.get("status_id"):
                log.info("%s: #%s todo skipped: no version/stage to condition the move on", self.agent.name, label)
                return False                         # fail closed: never an unconditional move
            # atomic on the server: a change after the read above is a 409, not an overwrite
            self.mesh.move(tid, todo, expected_version=version, expected_status_id=fresh["status_id"])
            return True
        except MeshError as e:
            if e.status == 409:
                log.info("%s: #%s todo skipped: card changed since read (cas_conflict)", self.agent.name, label)
            else:
                log.warning("%s: route #%s: move: %s", self.agent.name, label, e)
            return False

    # ------------------------------------------------------------------ phases
    def heartbeat(self) -> None:
        mono = time.monotonic()
        self._sweep_fences()
        for a in self.store.by_state(self.agent.name, ACTIVE):
            if a.state != "running" and not (a.wait or {}).get("interactive_prompt_intent"):
                continue               # only this protocol's pending outbox keeps its existing lease
            if a.state == "running":
                self._guard(a, "fence", self._watch_fence)
            if not a.checkout.get("token") or mono - self._last_beat.get(a.id, 0) < self.cfg.heartbeat_seconds:
                continue
            self._last_beat[a.id] = mono
            self._guard(a, "heartbeat", self._beat)

    def _beat(self, a: Attempt) -> None:
        try:
            self._renew_gate(a)
        except Exception as e:                     # never cost the checkout heartbeat
            log.warning("%s: renew gate #%s: %s", self.agent.name, a.task8, e)
        co = Checkout(a.task_id, a.checkout["token"], a.checkout.get("generation"), "",
                      a.checkout.get("session_id", a.id), a.checkout.get("request_id", ""))
        try:
            self.mesh.heartbeat(co, self.cfg.checkout_ttl_minutes)
        except MeshError as e:
            if e.status in (403, 404, 409):
                # The agent checked the task out itself (same identity, new token) or
                # someone took it over. Either way our token is dead: stop renewing it.
                try:
                    task = self._task(a.task_id)
                except MeshError:
                    return                         # unknown: keep the token, ask again next beat
                closed = bool(task) and self.cats.category(task) in ("done", "cancelled")
                if closed and a.id not in self._closed_seen:
                    # closed once: an agent that closed its own card may still be writing;
                    # keep the token so the next beat confirms before stopping it
                    self._closed_seen.add(a.id)
                    return
                if not closed and self.cfg.checkout_fence:
                    # A card that is not closed: whoever holds it now (the agent's own checkout under
                    # the same identity, another lane, nobody) did not get it from this turn. The turn
                    # stops; nothing more is written under this attempt. A work card in review was
                    # handed over: see _lock_lost.
                    self._lock_lost(a, self._lock_loss_reason(a, task or None), task or None)
                    return
                # closed: the lock went with the card, nothing was lost
                kind = ("checkout_released_on_close" if closed
                        else "checkout_released_by_review" if self._left_to_review(a, task) else "checkout_lost")
                self.store.event(a.id, kind, str(e))
                self._withdraw_fence(a)
                self.store.update(a, checkout={})
                if closed:
                    self.store.event(a.id, "kill", "task closed while the turn ran")
                    self._kill(a)
            else:
                raise
        else:
            # Mesh can accept the checkout heartbeat on a card it already closed while the
            # server run lease is gone (renew: writer_lease_mismatch); read the status too,
            # and stop on the second consecutive closed observation as above.
            if self._card_closed(a):
                if a.id not in self._closed_seen:
                    self._closed_seen.add(a.id)
                    return
                self.store.event(a.id, "checkout_released_on_close", "heartbeat accepted on a closed card")
                self._withdraw_fence(a)
                self.store.update(a, checkout={})
                self.store.event(a.id, "kill", "task closed while the turn ran")
                self._kill(a)
            else:
                self._closed_seen.discard(a.id)

    def _card_closed(self, a: Attempt) -> bool | None:
        """True/False once Mesh answered whether the card is done/cancelled; None when it
        could not be read (unknown is not closed)."""
        try:
            task = self._task(a.task_id)
            return bool(task) and self.cats.category(task) in ("done", "cancelled")
        except MeshError:
            return None

    def _start_refused_unsent(self, a: Attempt, intent: dict) -> bool:
        """The launch of this retryable headless ``intent`` is still proven a start its CLI refused before any
        conversation (``HEADLESS_START_UNSENT``): the attempt's journal names that very launch and its log
        reads so with the intent's own harness."""
        harness = str(intent.get("harness") or "")
        if harness != self.agent.harness and harness not in self.alt_adapters:
            return False                        # no adapter of that harness reads this log any more
        try:
            if hashlib.sha256(intent["prompt"].encode("utf-8")).hexdigest() != intent.get("sha256"):
                return False
            if any(e.get("type") == "mesh_runner.prompt_ack" for e in read_events(Path(intent["log_path"]))):
                return False
            return self._headless_verdict(dataclasses.replace(a, harness=harness), intent)[0] == HEADLESS_START_UNSENT
        except (OSError, ValueError, KeyError, TypeError, AttributeError, UnicodeError):
            return False

    def _headless_quota_unbound(self, a: Attempt, intent: dict, result: TurnResult | None = None) -> bool:
        """The provider's account limit ended a headless turn before the harness
        bound it to a session: the native process ran (journal ``native-exec-confirmed``/``native-exited`` for
        this exact token and pending text), its stream names no session, and the CLI's own terminal failure,
        as the adapter types it, is the account's limit (not an authentication or version refusal; limit words
        in the output of the turn's commands do not count), and so is every other terminal failure the log
        names. Nothing binds the prompt to a session the Runner could resume, so it is kept for fresh account
        admission, as a pre-send quota failure is.
        ``result``: the adapter's reading of the intent's log, when the caller already has it."""
        harness = intent.get("harness")
        if intent.get("kind") != "headless" or harness not in ("kimi", *neurohub.PROVIDERS):
            return False
        try:
            if hashlib.sha256(intent["prompt"].encode("utf-8")).hexdigest() != intent.get("sha256"):
                return False
            journal = interactive.read_delivery(interactive.agent_dir(self.cfg.state_dir, self.agent.name), a.id)
            if (journal.get("token") != intent.get("token") or journal.get("sha256") != intent.get("sha256")
                    or journal.get("phase") not in ("native-exec-confirmed", "native-exited")):
                return False
            path = Path(intent["log_path"])
            if harness != self.agent.harness and harness not in self.alt_adapters:
                return False                      # no adapter of that harness reads this log any more
            adapter = self.adapter_for(harness)
            if result is None:
                result = adapter.parse(path)
            if harness in neurohub.PROVIDERS:
                return self._neurohub_unsent(adapter, read_events(path), result, journal) == HEADLESS_QUOTA_UNBOUND
            # every terminal failure the log names, when the CLI can name more than one: a limit line
            # beside a different typed failure is contradictory evidence, not proof
            named = adapter.failure_sources(path)
            if any(e.get("type") == "mesh_runner.prompt_ack" for e in read_events(path)):
                return False
        except (OSError, ValueError, KeyError, TypeError, AttributeError, UnicodeError):
            return False
        failure = result.error_details or result.error
        return (result.finished and result.is_error and not result.session_id and not result.auth_failed
                and not result.upgrade_required and not result.verification_required
                and bool(QUOTA_HINT.search(failure)) and bool(named)
                and all(QUOTA_HINT.search(x) for x in named))

    @staticmethod
    def _start_refusal_text(path: Path, result: TurnResult, typed_first: bool = False) -> str:
        """The CLI's own words for a refused start (local only): its typed error and its stderr, or with
        ``typed_first`` the typed error alone when the adapter read one, else the stderr."""
        try:
            stderr = path.with_suffix(".stderr").read_text(errors="replace")
        except OSError:
            stderr = ""
        typed = (result.error_details or result.error).strip()
        if typed_first and typed:
            return typed
        return f"{typed}\n{stderr}".strip()

    def _headless_start_refused(self, a: Attempt, journal: dict, path: Path, events: list[dict],
                                result: TurnResult) -> bool:
        """The native CLI of a headless turn exited on its own, with an error, before its stream opened a
        conversation: the gate recorded its exit (journal ``native-exited`` with a positive return code:
        not a signal, not a process still running), the stream names no session and the adapter reads
        nothing in it past the CLI's own start (``Adapter.stream_opened``), and the CLI said why. The
        prompt reached no model, so it is unsent; any harness. A limit, a login, an outage, the egress
        wrapper, a CLI the provider refuses as outdated, a provider or policy refusal or a missing
        session keeps its own reading: each has its own path, and this one would only spend the card's
        start budget on it. A source review keeps its reading too: it has its own end and never goes up
        to a lead.
        The gate writes ``native-exited`` only after it saw the CLI exit: a Runner stop signals the whole
        process group, the gate with it, and leaves the journal at ``native-exec-confirmed``."""
        code = journal.get("returncode")
        if (a.mode == source_review.MODE
                or journal.get("phase") != "native-exited" or type(code) is not int or code <= 0
                or result.session_id or self.adapter_for(a.harness).stream_opened(events)):
            return False
        text = self._start_refusal_text(path, result)
        return bool(text) and not (
            result.auth_failed or result.verification_required or result.upgrade_required
            or result.provider_refusal or result.rate_limit_rejected
            or QUOTA_HINT.search(text) or PROVIDER_OUTAGE_HINT.search(text) or EGRESS_HINT.search(text)
            or POLICY_REFUSAL_HINT.search(text) or NO_SESSION_HINT.search(text)
            or UNSUPPORTED_RESUME_HINT.search(text) or harness_hold.is_upgrade_required(text))

    def _end_after_start_refusals(self, a: Attempt, intent: dict) -> bool:
        """A headless start refused before any conversation (``HEADLESS_START_UNSENT``) is counted per attempt
        and harness, once per launch (its prompt token: reading the same launch again counts nothing). Below
        ``max_startup_failures`` in a row: False, and the caller keeps the exact prompt unsent for the next start. At the limit the same start on the same harness would be refused the same
        way, so the attempt ends here: the intent is archived in a mark (never consumed or replayed, pending
        wake deliveries stay undelivered) and the card goes up naming the CLI's words, as a turn whose
        session never began does in ``settle``. True when the attempt ended."""
        path = Path(intent["log_path"])
        text = self._start_refusal_text(path, self.adapter_for(a.harness).parse(path), typed_first=True)
        excerpt = startup_error_excerpt(text)
        # The host's view first (``start_hold``): this refusal is one (lane, card) observation of the
        # harness. With another card refused within the window the harness is held: the card is not the
        # cause, so it keeps its unsent prompt and its executor and its own run of refusals does not count.
        fp = str(intent.get("start_fp") or self._start_fingerprint(a.harness, a.task_id))
        held, added = start_hold.observe(self.store, a.harness, self.agent.name, a.task_id, fp, excerpt)
        if held:
            raw, record = start_hold.route(self.store, self.agent.name, a.harness)
            if record.get("state") == start_hold.PROBING and record.get("task") == a.task_id:
                # the probe of a lane back from its fallback was refused too: its next held launch may move it
                start_hold.set_route(self.store, self.agent.name, a.harness, raw,
                                     {**record, "state": start_hold.RETURNED, "cause": "probe_refused",
                                      "probe": False, "at": iso()})
            if (self.store.mark(self.agent.name, a.task_id, START_REFUSED) or ("",))[0]:
                self.store.mark(self.agent.name, a.task_id, START_REFUSED, "")
            self.store.event(a.id, "start_hold", json.dumps({"harness": a.harness, "since": held.get("since")}))
            log.warning("%s: #%s turn %s: the %s CLI exited before it opened a conversation; host start hold "
                        "since %s: %s", self.agent.name, a.task8, intent.get("turn"), a.harness,
                        held.get("since"), excerpt)
            self._signal_start_hold(a.harness, held, added)
            self._set_resume_hold(a, time.monotonic() + start_hold.PAUSE_SECONDS,
                                  f"{a.harness} CLI refuses to start on this host; held")
            return False
        got = self.store.mark(self.agent.name, a.task_id, START_REFUSED)
        try:
            run = json.loads(got[0]) if got and got[0] else {}
        except ValueError:
            run = {}
        same = isinstance(run, dict) and run.get("attempt") == a.id and run.get("harness") == a.harness
        token = str(intent.get("token") or "")
        if same and token and run.get("token") == token:
            count = int(run.get("count") or 0)          # this launch was counted already
        else:
            count = (int(run.get("count") or 0) if same else 0) + 1
            self.store.mark(self.agent.name, a.task_id, START_REFUSED,
                            json.dumps({"attempt": a.id, "harness": a.harness, "count": count, "token": token}))
            self.store.event(a.id, "headless_start_refused", json.dumps({"harness": a.harness, "count": count}))
            log.warning("%s: #%s turn %s: the %s CLI exited before it opened a conversation (%d in a row): %s",
                        self.agent.name, a.task8, intent.get("turn"), a.harness, count, excerpt)
        if count < self.cfg.max_startup_failures:
            # the retry waits a pause: a refusal of another card in it shows the cause is the host's
            self._set_resume_hold(a, time.monotonic() + start_hold.PAUSE_SECONDS,
                                  f"{a.harness} CLI refused to start; retry after a pause")
            self._start_pause_read.add(a.id)
            self.store.mark(self.agent.name, a.task_id, START_PAUSE, json.dumps(
                {"attempt": a.id, "until": iso(now() + dt.timedelta(seconds=start_hold.PAUSE_SECONDS))}))
            return False
        try:
            task = self._task(a.task_id)
        except MeshError:
            return False                    # unread: kept unsent; the next refusal decides again
        if not self._still_ours(task, a.mode):
            return False                    # the card left: the ordinary paths end the attempt
        wait = {k: v for k, v in a.wait.items() if k != "interactive_prompt_intent"}
        record = json.dumps({"intent": intent, "reason": "headless start refused", "at": iso()})
        if not self.store.update_with_marks(a, {"start_refused_intent:" + a.id: record, START_REFUSED: ""},
                                            expect=a.state, expect_wait=a.wait, wait=wait):
            return False
        a = self.store.get(a.id)
        self.store.event(a.id, "prompt_ended_by_start_refusal", a.harness)
        # like ``prompt_unsent_reconciled``: names the launch it cancels, so a metric drops that start
        self.emit("prompt_ended_by_start_refusal", a, harness=a.harness, count=count, delivery=intent["token"],
                  launched_turn=intent.get("turn"), delivered=False)
        public_error = public_harness_error(text) + f" — startup: `{excerpt}`"
        self._give_up(a, task, f"the {a.harness} CLI did not start a session in {count} launches "
                               f"(it exited before it opened a conversation): {public_error}")
        return True

    def _recover_headless_prompt(self, a: Attempt, intent: dict) -> str:
        resolution, source = self._headless_verdict(a, intent)
        if resolution != "completed":
            return resolution
        with Path(intent["log_path"]).open("ab") as fh:
            fh.write(("\n" + json.dumps({"type": "mesh_runner.prompt_ack", "token": intent["token"],
                      "sha256": intent["sha256"], "recovered_from": source}) + "\n").encode())
            fh.flush()
            os.fsync(fh.fileno())
        return "completed"

    @staticmethod
    def _neurohub_unsent(adapter: Adapter, events: list[dict], result: TurnResult, journal: dict) -> str:
        if (journal.get("phase") != "native-exited" or type(journal.get("returncode")) is not int
                or journal["returncode"] <= 0 or not result.finished or adapter.stream_opened(events)
                or any(e.get("type") == "mesh_runner.prompt_ack" for e in events)):
            return ""
        return {
            "auth": NEUROHUB_AUTH_UNSENT,
            "quota": HEADLESS_QUOTA_UNBOUND,
            "rate_limit": NEUROHUB_BACKOFF_UNSENT,
            "unavailable": NEUROHUB_BACKOFF_UNSENT,
            "session_missing": NEUROHUB_SESSION_MISSING,
        }.get(result.provider_status, "")

    def _headless_verdict(self, a: Attempt, intent: dict) -> tuple[str, str]:
        """What the native evidence of an ended headless turn says about its prompt, read only:
        ``("completed", <evidence>)`` when it acknowledges this exact input (``_recover_headless_prompt``
        then writes the ack), else the unresolved reason and ``""``."""
        journal = interactive.read_delivery(interactive.agent_dir(self.cfg.state_dir, self.agent.name), a.id)
        if journal.get("token") != intent.get("token") or journal.get("sha256") != intent.get("sha256"):
            return "identity-mismatch", ""
        if journal.get("phase") in ("reserved", "received", "native-exec-error", "launch-probe-denied"):
            return "unsent", ""                 # native Popen has not succeeded
        if journal.get("phase") not in ("native-exec-confirmed", "native-exited"):
            return "headless-exec-unconfirmed", ""
        path = Path(intent["log_path"])
        adapter = self.adapter_for(a.harness)
        result = adapter.parse(path)
        events = read_events(path)
        if a.harness in neurohub.PROVIDERS:
            disposition = self._neurohub_unsent(adapter, events, result, journal)
            if disposition == NEUROHUB_SESSION_MISSING and not intent.get("resume"):
                return HEADLESS_START_UNSENT, ""
            if disposition:
                return disposition, ""
            if result.provider_status == "delivery_unknown":
                return NEUROHUB_DELIVERY_UNKNOWN, ""
            if not result.finished or result.provider_status == "error":
                if self._headless_start_refused(a, journal, path, events, result):
                    return HEADLESS_START_UNSENT, ""
                if not result.finished:
                    return "headless-native-result-incomplete", ""
            if not intent.get("session_id") or result.session_id != intent["session_id"]:
                return "headless-native-session-mismatch", ""
            code = journal.get("returncode")
            if (journal.get("phase") != "native-exited" or type(code) is not int
                    or code < 0 or (result.provider_status == "ok") != (code == 0)):
                return "headless-native-exit-mismatch", ""
            return "completed", "headless.bound-terminal"
        accepted = (headless_acceptance.accepted(
            interactive.agent_dir(self.cfg.state_dir, self.agent.name), a.id, intent)
            if a.harness == "claude" else
            [e.get("thread_id") for e in events if e.get("type") == "thread.started"] == [result.session_id]
            and bool(result.session_id)
            and len([e for e in events if e.get("type") == "turn.started"]) == 1)
        refused_start = not accepted and self._headless_start_refused(a, journal, path, events, result)
        if not result.finished and not accepted and not refused_start:
            return "headless-native-result-incomplete", ""
        if not result.session_id and accepted and a.harness == "claude":
            result.session_id = intent["session_id"]
        if not result.session_id and self._headless_quota_unbound(a, intent, result):
            return HEADLESS_QUOTA_UNBOUND, ""
        if a.harness == "agy" and not result.session_id and result.is_error and not events:
            if EGRESS_HINT.search(result.error_details):
                # the egress wrapper refused before the native CLI started: no stream, no conversation
                return "unsent", ""
            if result.auth_failed:
                # the CLI refused its login before it opened a conversation: the prompt reached no model
                return AGY_AUTH_UNSENT, ""
        if refused_start:
            return HEADLESS_START_UNSENT, ""
        if not result.session_id or (intent.get("session_id") and result.session_id != intent["session_id"]):
            return "headless-native-session-mismatch", ""
        # A unique per-turn file is owned by the registered process group. The
        # whole group is gone before this method is called. A unique, session-bound
        # native terminal result acknowledges this input, including an error result;
        # delivery is not task success. Without a terminal, an exact native input
        # acceptance receipt is required. Ambiguous terminal evidence never ACKs.
        if a.harness == "claude":
            # One process, one input: a background task finishing in the same session adds its own `result`
            # (num_turns 0) before or after the turn's. Several terminals all bound to this session carry at
            # least the evidence of one; a terminal of any other session is ambiguous and never ACKs.
            terminals = [e for e in events if e.get("type") == "result"]
            if any(t.get("session_id") != result.session_id for t in terminals):
                return "headless-native-terminal-mismatch", ""
            if not terminals and not accepted:
                return "headless-native-terminal-mismatch", ""
        elif a.harness in ("kimi", "zcode", "agy"):
            # print modes write no acceptance receipt: only a finished, session-bound stream acknowledges
            if not result.finished:
                return "headless-native-terminal-mismatch", ""
        else:
            sessions = [e.get("thread_id") for e in events if e.get("type") == "thread.started"]
            terminals = [e for e in events if e.get("type") in ("turn.completed", "turn.failed")]
            if sessions != [result.session_id] or len(terminals) > 1 or (not terminals and not accepted):
                return "headless-native-terminal-mismatch", ""
        return "completed", ("headless.native-accepted" if accepted and not result.finished
                             else "headless.bound-terminal")

    def _reconcile_interactive_prompt(self, a: Attempt) -> bool:
        """Only an exact driver acknowledgement consumes the durable prompt outbox.

        No ack is ambiguous, even if the driver exited: keep the pending wake and
        authority in UNKNOWN rather than retry a possibly accepted prompt.
        """
        intent = (a.wait or {}).get("interactive_prompt_intent")
        if not isinstance(intent, dict):
            return True                     # attempts predating this protocol are unchanged
        if intent.get("retryable") and a.state == "unknown":
            self._recover_restored_unsent_scope(a)
            return False                    # all other changed scopes retain the ordinary fence
        # A live turn still uses the existing timeout/progress watchdog; its
        # outbox stays pending until the driver's durable end-of-turn ack.
        if a.pid and not self._turn_over(a):
            return False
        def exact_ack():
            return any(e.get("type") == "mesh_runner.prompt_ack"
                       and e.get("token") == intent.get("token")
                       and e.get("sha256") == intent.get("sha256")
                       for e in read_events(Path(intent["log_path"])))
        ack = exact_ack()
        resolution = "ack-identity-mismatch"
        if not ack:
            try:
                if intent.get("kind") == "headless":
                    resolution = self._recover_headless_prompt(a, intent)
                else:
                    resolution = delivery_recovery.recover(
                        interactive.agent_dir(self.cfg.state_dir, self.agent.name), a.id, intent, self.agent.name, self._tmux,
                        self.store.other_sessions(a.id))
            except (OSError, ValueError, KeyError, TypeError):
                resolution = "native-evidence-unreadable"
            if (intent.get("harness") in neurohub.PROVIDERS and intent.get("resolution") == NEUROHUB_DELIVERY_UNKNOWN
                    and resolution != "completed"):
                # Losing the original log or journal cannot establish that the paid request was unsent.
                resolution = NEUROHUB_DELIVERY_UNKNOWN
            if resolution == HEADLESS_START_UNSENT:
                if self._end_after_start_refusals(a, intent):
                    return False
                resolution = "unsent"           # below the limit: the exact prompt is kept for the next start
            if resolution in ("unsent", "quota-unsent", HEADLESS_QUOTA_UNBOUND, AGY_AUTH_UNSENT,
                              NEUROHUB_AUTH_UNSENT, NEUROHUB_BACKOFF_UNSENT, NEUROHUB_SESSION_MISSING):
                backoff = None
                if resolution == NEUROHUB_BACKOFF_UNSENT:
                    result = self.adapter_for(a.harness).parse(Path(intent["log_path"]))
                    delay = max(GATE_HOLD_SECONDS, result.retry_after_seconds or 0)
                    backoff = time.time() + delay
                    resolution = "unsent"
                if resolution == NEUROHUB_SESSION_MISSING:
                    resolution = "unsent"
                if resolution in (AGY_AUTH_UNSENT, NEUROHUB_AUTH_UNSENT):
                    # the login of that launch is held; the next admission meets the hold and runs the
                    # ordinary auth path (operator signal, on_auth route). Not an auth-only turn: the
                    # unsent path below already restores the prior turn count, so the budget is untouched.
                    self._record_authentication_failure(a, auth_only=False)
                    resolution = "unsent"
                if resolution != "unsent":
                    # Use the same quota policy as a failed accepted turn, but do
                    # not consume this undelivered prompt or its pending marks.
                    # The operator reads the failed log before prior is restored.
                    self.store.mark(self.agent.name, a.task_id, "quota_admission_required", a.id)
                    self._release_gate(a, "pre-send-quota")
                    self._route_limit(a, None, lambda: self._limit_text(intent.get("log_path")))
                else:
                    # The turn is over and its writer gone, so the capacity its gate
                    # consumed goes back like at any other turn end. Kept, it outlived the turn:
                    # dead slots filled the lane's identity cap and every later admit was refused.
                    self._release_gate(a, "pre-send-unsent")
                # The durable phase precedes every native paste, not an inference
                # from an empty log. The former driver is gone (or never registered).
                # A headless quota end ran the native process, but bound no session
                # the next turn could resume: the same exact prompt is kept.
                unbound = resolution == HEADLESS_QUOTA_UNBOUND
                prior = intent["prior"]
                retry = {**intent, "retryable": True}
                if backoff is not None:
                    retry["neurohub_retry_after"] = backoff
                wait = {**a.wait, "interactive_prompt_intent": retry}
                if self.life.to_ready(a, marks={}, expect=a.state, expect_wait=a.wait,
                         wait=wait, pid=0, stamp="", leader_done_at="",
                         note=("the provider limit ended the native turn before it bound a session" if unbound
                               else "native send never began")
                              + "; exact pending prompt will use normal admission", **prior):
                    kind = "prompt_quota_unbound_reconciled" if unbound else "prompt_unsent_reconciled"
                    self.store.event(a.id, kind, intent["token"])
                    # not a start: names the launch it cancels (its ``start``/``resume`` carries the same
                    # ``delivery``); ``turn`` here is the restored count, ``launched_turn`` the launch's own
                    self.emit(kind, a, delivery=intent["token"], launched_turn=intent.get("turn"), delivered=False)
                return False
            if resolution == "completed":
                proof = ("headless.bound-terminal" if intent.get("kind") == "headless" else
                         "codex.session-turn-notify-rollout" if intent.get("harness") == "codex" else
                         "claude.session-prompt-id-stop")
                self.store.event(a.id, "prompt_native_result_recovered", proof)
                self.emit("prompt_native_result_recovered", a)
                ack = exact_ack()
        if ack and a.turns == intent.get("turn") and a.log_path == intent.get("log_path"):
            wait = dict(a.wait)
            marks = {}
            for key in ("ci_delivery", "ci_action_delivery", "queue_delivery"):
                delivery = wait.pop(key, None)
                if delivery:
                    marks[delivery["key"]] = delivery["value"]
                    marks.update(delivery.get("terminal_marks", {}))
                    if key == "queue_delivery":
                        marks[queue_wait.FLOOR_KEY] = delivery["floor"]
            if (self.store.mark(self.agent.name, a.task_id, START_REFUSED) or ("",))[0]:
                marks[START_REFUSED] = ""       # a delivered prompt ends a run of refused starts
            harness, fp = str(intent.get("harness") or a.harness), str(intent.get("start_fp") or "")
            if fp and start_hold.succeeded(self.store, harness, fp):
                # the probe (or a launch of the same configuration) got a conversation: the host's start
                # hold of that configuration lifts for every lane
                self.store.event(a.id, "start_hold_lifted", harness)
                self.emit("start_hold_lifted", a, harness=harness)
                log.warning("%s: #%s the %s CLI started a conversation again; host start hold lifted",
                            self.agent.name, a.task8, harness)
            wait.pop("interactive_prompt_intent")
            wait.pop("unsent_scope_recovery", None)
            return self.life.to_running(a, marks=marks, expect=a.state, expect_wait=a.wait,
                       wait=wait, wake_text="", note="",
                       source_read_at=intent["source_read_at"])
        if not ack and (self._end_after_own_lock_stop(a, intent, resolution)
                        or self._end_after_own_cut(a, intent, resolution)):
            return False
        if a.state != "unknown" or intent.get("resolution") != resolution:
            wait = {**a.wait, "interactive_prompt_intent": {**intent, "resolution": resolution}}
            if self.life.to_unknown(a, marks={}, expect=a.state, expect_wait=a.wait, wait=wait,
                                 note="mandatory delivery pending: " + resolution + "; native evidence or owner resolution required"):
                self.store.event(a.id, "prompt_delivery_unknown", resolution)
                if a.harness in neurohub.PROVIDERS and a.log_path == intent.get("log_path"):
                    partial = self.adapter_for(a.harness).parse(Path(a.log_path))
                    if partial.usage or partial.cost_usd is not None:
                        self._report_spend(a, partial)
                stderr_path = Path(intent["log_path"]).with_suffix(".stderr")
                try:
                    stderr = stderr_path.read_text(errors="replace")[-2000:]
                except OSError:
                    stderr = ""
                # Diagnose a refused/crashed harness without turning its prose into
                # delivery evidence or authorizing another writer.
                diagnostic = ("; " + public_harness_error(stderr)) if stderr.strip() else ""
                taken = (resolution == delivery_recovery.TAKEN_THEN_FAILED or delivery_recovery.journal_accepted(
                    interactive.agent_dir(self.cfg.state_dir, self.agent.name), a.id, intent))
                self._comment(a.task_id, unknown_comment(resolution, diagnostic, self._turn_gone(a), taken),
                              key=f"unknown|{a.id}|{a.turns}")
                self.emit("prompt_delivery_unknown", a, pending=True, reason=resolution,
                          action="native-evidence-reconciliation")
                self._unknown_alert(a, intent, resolution, taken)
                log.warning("%s #%s turn %s: mandatory delivery pending: %s; native evidence or owner resolution required",
                            self.agent.name, a.task8, intent.get("turn"), resolution)
        return False

    def _end_after_own_lock_stop(self, a: Attempt, intent: dict, resolution: str) -> bool:
        """This turn was stopped by the Runner itself for a lost lock (``lock_lost_stop`` of this turn) and its
        process group is gone: the end of the turn is known, whatever native recovery can still read. (The stop
        closes the window, and ``interactive.forget`` drops its hook events with it, so recovery reads
        ``cursor-mismatch``.) The attempt ends as a settled lock-lost turn ends: ``failed``, ``checkout lost: …``,
        nothing written on the card. The intent is archived in a mark, never consumed or replayed (as
        ``_end_unknown`` archives it), so pending wake deliveries stay undelivered. No ``unknown`` hold and no
        operator alert. False when the Runner did not stop this turn for a lost lock, or the attempt moved."""
        if intent.get("turn") != a.turns:
            return False
        lost = self._lock_loss_stop(a)
        if lost is None:
            return False
        wait = {k: v for k, v in a.wait.items() if k != "interactive_prompt_intent"}
        record = json.dumps({"intent": intent, "reason": "checkout lost: " + lost, "observed": resolution,
                             "at": iso()})
        if not self.store.update_with_marks(a, {"lock_lost_intent:" + a.id: record}, expect=a.state,
                                            expect_wait=a.wait, wait=wait):
            return False
        a = self.store.get(a.id)
        self.store.event(a.id, "prompt_ended_by_lock_loss", resolution)
        self.emit("prompt_ended_by_lock_loss", a, reason=lost, observed=resolution)
        log.info("%s: #%s turn %s stopped for a lost lock (%s): its prompt is archived, not replayed",
                 self.agent.name, a.task8, intent.get("turn"), lost)
        self._finish(a, "failed", f"checkout lost: {lost}", lock_lost=True)
        return True

    OWN_CUTS = ("turn exceeded ", "turn watchdog: ")

    def _own_cut(self, a: Attempt) -> str | None:
        """The ``kill`` with which the Runner itself cut the current turn at its limits (``turn exceeded N min``,
        ``turn watchdog: …``), if it did. Keyed by the turn: only a kill recorded after this turn's ``launch``."""
        cut = None
        for _, kind, detail in reversed(self.store.events(a.id)):
            if kind == "kill" and cut is None and (detail or "").startswith(self.OWN_CUTS):
                cut = detail
            elif kind == "launch":
                try:
                    row = json.loads(detail)
                except ValueError:
                    return None
                return cut if isinstance(row, dict) and row.get("turn") == a.turns else None
        return None

    def _end_after_own_cut(self, a: Attempt, intent: dict, resolution: str) -> bool:
        """The Runner itself cut this turn at its limits (``_own_cut``) after the driver's journal recorded that the
        session took THIS prompt (``accepted``), and the turn's process group is gone: the end of the turn is known,
        whatever native recovery can still read. (The cut window looks idle, so any start on the host may close it
        to make room, and ``interactive.forget`` drops its hook events: ``cursor-mismatch``.) The attempt ends as the
        quiet rule ends an ``unknown`` one, without the hold and the operator alert: the intent is archived in a mark,
        never consumed or replayed, the window closes, the card starts in a new attempt. A journal short of
        ``accepted`` is left to the ``unknown`` path: there the delivery itself is unproven. False when the Runner
        did not cut this turn, the session did not take this prompt, or the attempt moved."""
        if intent.get("turn") != a.turns:
            return False
        cut = self._own_cut(a)
        if cut is None or not delivery_recovery.journal_accepted(
                interactive.agent_dir(self.cfg.state_dir, self.agent.name), a.id, intent):
            return False
        wait = {k: v for k, v in a.wait.items() if k != "interactive_prompt_intent"}
        record = json.dumps({"intent": intent, "reason": cut, "observed": resolution, "at": iso()})
        if not self.store.update_with_marks(a, {"own_cut_intent:" + a.id: record}, expect=a.state,
                                            expect_wait=a.wait, wait=wait):
            return False
        a = self.store.get(a.id)
        self._close_window(a)
        self.store.event(a.id, "prompt_ended_by_own_cut", resolution)
        self.emit("prompt_ended_by_own_cut", a, reason=cut, observed=resolution)
        self._comment(a.task_id, own_cut_comment(cut), key=f"own-cut|{a.id}|{a.turns}")
        log.info("%s: #%s turn %s cut by the Runner (%s) after the session took its prompt: archived, not replayed",
                 self.agent.name, a.task8, intent.get("turn"), cut)
        self._finish(a, "completed", f"{cut}; the session had taken the prompt; not sent again")
        return True

    def _recover_restored_unsent_scope(self, a: Attempt) -> bool:
        directory = interactive.agent_dir(self.cfg.state_dir, self.agent.name)
        if (a.agent != self.agent.name or not delivery_recovery.unknown_restored_unsent(
                self.store.db, directory, a.id, self.agent.name, self._tmux)):
            return False
        task = self._task(a.task_id)
        if not self._still_ours(task, a.mode) or not self._release_legacy_gate(a):
            return False
        intent = a.wait["interactive_prompt_intent"]
        wait = dict(a.wait)
        wait.pop("interactive_prompt_intent")
        journal = interactive.read_delivery(directory, a.id)
        if not delivery_recovery.legacy_journal_unsent(journal, intent):
            return False
        wait["unsent_scope_recovery"] = {"intent": intent, "journal": journal,
                                        "workspaces": list(a.workspaces)}
        # Archive and retire atomically. Neither the old journal nor any delivery
        # receipt is changed; only the new real native ACK may consume the wake.
        archive = "unsent_scope_archive:" + a.id + ":" + intent["token"]
        def still_owned():
            current = self.store.get(a.id)
            return (current is not None and current.workspaces == a.workspaces
                    and delivery_recovery.legacy_writer_stopped(
                        directory, a.id, intent, self.agent.name, self._tmux))
        return self.life.to_ready(a, marks={archive: json.dumps(intent),
            archive + ":journal": json.dumps(journal)}, expect="unknown",
            expect_wait=a.wait, validate=still_owned, wait=wait,
            note="unsent request retained after verified checkpoint path restore; fresh admission required")

    def _restored_unsent_ready(self, a: Attempt) -> bool:
        saved = a.wait.get("unsent_scope_recovery") if a else None
        if (not isinstance(saved, dict) or a.pid or a.state != "ready" or a.session_id
                or "interactive_prompt_intent" in a.wait):
            return False
        intent = saved.get("intent")
        if not isinstance(intent, dict) or saved.get("workspaces") != list(a.workspaces):
            return False
        archive = self.store.mark(self.agent.name, a.task_id,
                                 "unsent_scope_archive:" + a.id + ":" + str(intent.get("token")))
        journal_mark = self.store.mark(self.agent.name, a.task_id,
            "unsent_scope_archive:" + a.id + ":" + str(intent.get("token")) + ":journal")
        directory = interactive.agent_dir(self.cfg.state_dir, self.agent.name)
        try:
            return (archive is not None and json.loads(archive[0]) == intent
                    and journal_mark is not None and json.loads(journal_mark[0]) == saved.get("journal")
                    and delivery_recovery.legacy_journal_unsent(saved.get("journal"), intent)
                    and delivery_recovery.recovery_journal_safe(directory, a.id, saved["journal"])
                    and delivery_recovery.restored_scope_inventory(
                        self.store.db, a.id, self.agent.name, intent, list(a.workspaces))
                    and delivery_recovery.legacy_processes_stopped(
                        directory, a.id, intent, self.agent.name, self._tmux))
        except (ValueError, TypeError, KeyError):
            return False

    def _delivery_recheck_request(self, request: dict) -> str:
        if request['expires'] <= int(time.time()):
            return "rejected_expired"
        a = self.store.get(request['attempt'])
        if not a or a.agent != self.agent.name or a.task_id != request['task']:
            return "rejected_owner"
        try:
            expected = delivery_requests.identity(a)
            if any(request[k] != v for k, v in expected.items()):
                return "rejected_identity"
            if delivery_requests.evidence(self.cfg.state_dir, a) != request['evidence_sha256']:
                return "rejected_evidence_changed"
        except (OSError, ValueError, KeyError, TypeError):
            return "unresolved:native-evidence-unreadable"
        if a.pid and not self._turn_over(a):
            return "unresolved:whole-process-group-live"
        # Request has no outcome authority: use the same native validator/CAS as
        # normal recovery, including durable pre-send phase and exact terminal ACK.
        self._reconcile_interactive_prompt(a)
        current = self.store.get(a.id)
        intent = current.wait.get("interactive_prompt_intent")
        if not intent:
            if current.wait.get("unsent_scope_recovery"):
                return "resolved:durable-unsent-normal-admission"
            if self.store.mark(self.agent.name, a.task_id, "lock_lost_intent:" + a.id):
                return "resolved:own-lock-loss-stop"
            if self.store.mark(self.agent.name, a.task_id, "own_cut_intent:" + a.id):
                return "resolved:own-turn-cut"
            return "resolved:exact-native-terminal-ack"
        if intent.get("token") != request["token"]:
            return "unresolved:owner-state-changed"
        if intent.get("retryable") and current.state == "ready":
            return "resolved:durable-unsent-normal-admission"
        return "unresolved:" + intent.get("resolution", "native-proof-incomplete")

    def _retire_proven_unsent_intent(self, a: Attempt) -> bool:
        """Drop the delivery intent of an attempt that can no longer deliver it, but only on proof: no live
        process group, and the durable journal proves the native send never began for this exact token
        (`delivery_recovery.proven_unsent`). A terminal state alone is not proof; anything unproven keeps the
        intent and with it the drain guard. Compare-and-set on the row, so a concurrent change wins."""
        intent = (a.wait or {}).get("interactive_prompt_intent")
        if not isinstance(intent, dict) or intent.get("kind") != "interactive":
            return False
        if a.pid and group_alive(a.pid, a.stamp):
            return False
        try:
            proven = delivery_recovery.proven_unsent(
                interactive.agent_dir(self.cfg.state_dir, self.agent.name), a.id, intent,
                self.store.other_sessions(a.id))
        except (OSError, ValueError, KeyError, TypeError):
            return False
        if not proven:
            return False
        wait = {k: v for k, v in a.wait.items() if k != "interactive_prompt_intent"}
        if self.store.update_with_marks(a, {}, expect=a.state, expect_wait=a.wait, wait=wait):
            self.store.event(a.id, "prompt_intent_retired", intent.get("token", ""))
            self.emit("prompt_intent_retired", a, reason="proven-unsent")
            return True
        return False

    def _retire_proven_delivered_intent(self, a: Attempt) -> bool:
        """Drop the delivery intent of an ENDED attempt whose prompt was provably delivered and finished.

        An attempt closed by a path that did not know the outbox (a Runner without the intent protocol running
        over this store, e.g. during a restart) keeps a consumed intent forever and blocks every drain. Proof is
        the same as the ordinary consumer's: the driver's exact `prompt_ack` (token + sha256) in the intent's own
        log, for the same turn and log, plus the durable journal for this token at phase `accepted`, and no live
        process group. The state is not changed and nothing is re-sent; pending wake deliveries become their
        marks exactly as on the ordinary ack, so the delivered wake is not delivered again. Anything short of
        that (no ack, a mismatch, an unreadable journal or log) keeps the intent and the guard. Compare-and-set
        on the row, so a concurrent change wins."""
        intent = (a.wait or {}).get("interactive_prompt_intent")
        if (a.state not in FINISHED_ATTEMPT or not isinstance(intent, dict)
                or intent.get("kind") != "interactive"):
            return False
        if a.pid and group_alive(a.pid, a.stamp):
            return False
        if a.turns != intent.get("turn") or a.log_path != intent.get("log_path"):
            return False
        try:
            journal = interactive.read_delivery(interactive.agent_dir(self.cfg.state_dir, self.agent.name), a.id)
            if (journal.get("token") != intent.get("token") or journal.get("sha256") != intent.get("sha256")
                    or journal.get("phase") != "accepted"):
                return False
            if not any(e.get("type") == "mesh_runner.prompt_ack" and e.get("token") == intent.get("token")
                       and e.get("sha256") == intent.get("sha256") for e in read_events(Path(intent["log_path"]))):
                return False
        except (OSError, ValueError, KeyError, TypeError):
            return False
        wait = dict(a.wait)
        marks = {}
        for key in ("ci_delivery", "ci_action_delivery", "queue_delivery"):
            delivery = wait.pop(key, None)
            if delivery:
                marks[delivery["key"]] = delivery["value"]
                marks.update(delivery.get("terminal_marks", {}))
                if key == "queue_delivery":
                    marks[queue_wait.FLOOR_KEY] = delivery["floor"]
        wait.pop("interactive_prompt_intent")
        wait.pop("unsent_scope_recovery", None)
        if self.store.update_with_marks(a, marks, expect=a.state, expect_wait=a.wait, wait=wait):
            self.store.event(a.id, "prompt_intent_retired", intent.get("token", ""))
            self.emit("prompt_intent_retired", a, reason="proven-delivered")
            return True
        return False

    def _retire_terminal_intent(self, a: Attempt) -> bool:
        return self._retire_proven_unsent_intent(a) or self._retire_proven_delivered_intent(a)

    def _operator_resolution(self, a: Attempt) -> None:
        """End an ``unknown`` attempt on the operator's token (see op_resolve). The delivery stays
        unproven: the intent is archived in a mark, never consumed or replayed, and the card starts in a
        new attempt. A live process group is left alone: its own end settles the delivery."""
        reason = op_resolve.read(self.cfg.state_dir, a.id)
        if reason is None or a.state != "unknown":
            return
        if a.pid and not self._turn_over(a):
            return
        if not self._end_unknown(a, reason, "operator_resolution", "operator resolution: " + reason):
            return                           # the attempt moved under us: the token is read again next pass
        self._comment(a.task_id, "OPERATOR RESOLUTION: the attempt whose prompt delivery could not be proven is "
                      f"ended ({reason}). Its pending prompt was not replayed; the card starts in a new attempt.", key=f"operator-resolution|{a.id}")
        op_resolve.consume(self.cfg.state_dir, a.id)
        log.info("%s: #%s operator resolution: unknown attempt ended (%s)", self.agent.name, a.task8, reason[:120])

    def _end_unknown(self, a: Attempt, reason: str, event: str, note: str) -> bool:
        """The one way an ``unknown`` attempt ends without proof (operator token or the quiet rule): the
        intent is archived in a mark, never consumed or replayed; the window closes; the attempt completes
        and the card starts in a new attempt. False when the attempt moved under us."""
        intent = a.wait.get("interactive_prompt_intent")
        wait = {k: v for k, v in a.wait.items() if k != "interactive_prompt_intent"}
        archive = "operator_resolved_intent:" + a.id
        record = json.dumps({"intent": intent, "reason": reason, "at": iso()})
        if not self.store.update_with_marks(a, {archive: record}, expect="unknown", expect_wait=a.wait, wait=wait):
            return False
        a = self.store.get(a.id)
        self._close_window(a)
        self.store.event(a.id, event, reason)
        self._finish(a, "completed", note)
        return True

    def _turn_gone(self, a: Attempt) -> bool:
        return not a.pid or not group_alive(a.pid, a.stamp)

    def _unknown_alert(self, a: Attempt, intent: dict, resolution: str, taken: bool = False) -> None:
        """One operator signal per attempt and prompt that went to ``unknown`` (not per tick, not per lane):
        the same structured ``operator_alert`` event the host's events bridge pages, plus a warning. ``taken``:
        the driver's journal shows the session took this prompt."""
        key = "unknown:" + a.id + ":" + str(intent.get("token") or "")
        if not self.store.add_mark("_runtime", "_operator_alert_" + key, "sent", iso()):
            return
        what = ("the session took the prompt, worked and then failed"
                if resolution == delivery_recovery.TAKEN_THEN_FAILED else
                "the session took the prompt; the end of its turn could not be read" if taken else
                "the session did not confirm it took the prompt")
        if resolution == NEUROHUB_DELIVERY_UNKNOWN:
            text = (f"{self.agent.name} #{a.task8}: the request may have reached NeuroHub ({resolution}). "
                    f"The card needs delivery evidence or operator resolution at resolve.d/{a.id}.")
        else:
            text = (f"{self.agent.name} #{a.task8}: {what} ({resolution}); "
                    f"the card is held. It ends by itself {UNKNOWN_QUIET_MINUTES} min after its process is gone with no "
                    f"new evidence; resolve.d/{a.id} ends it now.")
        log.warning("operator alert [%s]: %s", key, text)
        self.emit("operator_alert", a, alert=key, since=iso(), text=text[:500], reason=resolution)

    def _quiet_resolution(self, a: Attempt) -> None:
        """End an ``unknown`` attempt nobody can settle any more: its turn process group is gone and the native
        evidence (journal, hook events, turn log, transcript) did not change for ``UNKNOWN_QUIET_MINUTES``. The
        same path as an operator token: no replay, the card starts in a new attempt. A live process or a changing
        evidence set is left to the ordinary paths.

        A retryable (proven-unsent) intent reaches ``unknown`` only when its scope changed under it (workspaces or
        harness, ``prompt_retry_scope_changed``); no ordinary path ends it but the narrow restored-scope recovery,
        tried first on every pass. It ends here the same way: on 2026-11-16/17 twelve such attempts stood for
        40 h with their cards, three of them questions other lanes waited on."""
        a = self.store.get(a.id) or a
        intent = (a.wait or {}).get("interactive_prompt_intent")
        if a.state != "unknown" or not isinstance(intent, dict):
            return
        if intent.get("harness") in neurohub.PROVIDERS and intent.get("resolution") == NEUROHUB_DELIVERY_UNKNOWN:
            # Time cannot establish whether the paid request reached the gateway.
            return
        unsent = bool(intent.get("retryable"))
        key = "unknown_quiet:" + a.id
        if a.pid and not self._turn_over(a):
            self.store.mark(self.agent.name, a.task_id, key, "")       # alive: the quiet clock starts again
            return
        try:
            seen = delivery_requests.evidence(self.cfg.state_dir, a)
        except (OSError, ValueError, KeyError, TypeError):
            # a read that fails (a file changing under it, a corrupt or unreadable file) is no proof of quiet: the clock starts again
            self.store.mark(self.agent.name, a.task_id, key, "")
            return
        mark = self.store.mark(self.agent.name, a.task_id, key)
        try:
            last = json.loads(mark[0]) if mark and mark[0] else {}
        except ValueError:
            last = {}
        if not isinstance(last, dict) or last.get("evidence") != seen or not isinstance(last.get("since"), (int, float)):
            self.store.mark(self.agent.name, a.task_id, key, json.dumps({"evidence": seen, "since": time.time()}))
            return
        quiet = time.time() - float(last["since"])
        if quiet < UNKNOWN_QUIET_MINUTES * 60:
            return
        reason = (f"runner: the turn process is gone and its evidence did not change for {int(quiet // 60)} min "
                  f"({'unsent prompt, scope changed' if unsent else intent.get('resolution') or 'delivery unproven'})")
        if not self._end_unknown(a, reason, "quiet_resolution", reason):
            return
        self.store.mark(self.agent.name, a.task_id, key, "")
        self._comment(a.task_id, (unsent_scope_comment if unsent else quiet_comment)(int(quiet // 60)),
                      key=f"quiet|{a.id}|{a.turns}")
        log.info("%s: #%s unknown attempt ended after %d quiet min (%s), no replay; the card returns to the queue",
                 self.agent.name, a.task8, quiet // 60, "unsent, scope changed" if unsent else "delivery unproven")

    def settle_terminal_intents(self) -> None:
        """Retire proven-unsent or proven-delivered intents left on ended attempts, at most once a minute."""
        if time.monotonic() < getattr(self, "_terminal_intent_next", 0):
            return
        self._terminal_intent_next = time.monotonic() + 60
        for a in self.store.terminal_with_intent(self.agent.name):
            self._guard(a, "retire-intent", self._retire_terminal_intent)

    def settle_finished(self) -> None:
        self.settle_terminal_intents()
        self._release_ended(fresh=True)        # every ended turn's reservation first: one settle may take minutes
        for a in self.store.by_state(self.agent.name, ACTIVE):
            self._release_ended()              # and of a turn that ended while an earlier one settled
            current = self.store.get(a.id)
            if current is not None and current.state in ACTIVE:
                self._settle_attempt(current)
        self._settle_armed = True

    def _settle_attempt(self, a: Attempt) -> None:
        """Settle one active attempt if its turn is over (the body of ``settle_finished``)."""
        if (a.wait or {}).get("interactive_prompt_intent"):
            if a.state == "unknown" and op_resolve.read(self.cfg.state_dir, a.id) is not None:
                self._guard(a, "operator-resolution", self._operator_resolution)
                return
            self._guard(a, "prompt-delivery", lambda x:
                self._reconcile_interactive_prompt(x) and self._turn_over(x) and self.settle(x))
            current = self.store.get(a.id)
            if current is not None and current.state == "unknown":
                self._guard(current, "quiet-resolution", self._quiet_resolution)
            return
        if not a.pid:
            created = parse_time(a.created_at)
            if created and now() - created > dt.timedelta(minutes=5):
                # crashed between reservation and spawn in an earlier run: nothing ran
                self._guard(a, "abort", lambda x: self._finish(x, "aborted", "no process was started"))
            return
        self._guard(a, "settle", lambda x: self._turn_over(x) and self.settle(x))

    def _turn_ended(self, a: Attempt) -> bool:
        """The running turn's whole process group is gone. Our own child is reaped first
        (``Popen.poll`` keeps its exit status), so its leader is not left a zombie; a leader still
        running costs one non-blocking ``waitpid`` and nothing else."""
        if a.state != "running" or not a.pid:
            return False
        proc = self.procs.get(a.id)
        if proc is not None and proc.poll() is None:
            return False
        return not group_alive(a.pid, a.stamp)

    def _settles_on_its_ack(self, a: Attempt) -> bool:
        """A turn that is over goes to ``settle()`` (whose first act is the gate release): no prompt
        intent, the driver's exact acknowledgement of this turn's prompt, or (headless) native
        evidence that ``_reconcile_interactive_prompt`` turns into that acknowledgement. Anything
        else may keep the card's authority, and its writer slot, in UNKNOWN: the release waits for
        the settle step to decide."""
        intent = (a.wait or {}).get("interactive_prompt_intent")
        if not isinstance(intent, dict):
            return True
        if intent.get("retryable") or a.turns != intent.get("turn") or a.log_path != intent.get("log_path"):
            return False
        try:
            if self._prompt_acked(intent):
                return True
            return intent.get("kind") == "headless" and self._headless_verdict(a, intent)[0] == "completed"
        except (OSError, ValueError, KeyError, TypeError):
            return False

    def _prompt_acked(self, intent: dict) -> bool:
        return any(e.get("type") == "mesh_runner.prompt_ack"
                   and e.get("token") == intent.get("token")
                   and e.get("sha256") == intent.get("sha256")
                   for e in read_events(Path(intent["log_path"])))

    def _release_ended(self, fresh: bool = False) -> list[str]:
        """Give back the gate reservation of every running turn that has ended, before any of them is
        settled. Settling one turn can take minutes (its outcome, the checkpoint of its worktrees),
        and the reservation of a turn that ended meanwhile was held all that time: another lane's
        start was refused for a capacity slot nobody used. ``settle()`` then skips the release it
        would begin with (``_gate_returned``, keyed by the turn). An ended turn whose release the
        settle step must decide is read once, not at every unit of a loop (``_held_ended``, read
        again when ``fresh``: at each settle pass). The ids of the ended turns."""
        ended, running = [], self.store.by_state(self.agent.name, ("running",))
        turns = {(a.id, a.turns) for a in running}
        self._gate_returned &= turns                                   # ended otherwise: forget
        self._held_ended = set() if fresh else self._held_ended & turns
        for a in running:
            if not self._turn_ended(a):
                continue
            ended.append(a.id)
            turn = (a.id, a.turns)
            if turn in self._gate_returned or turn in self._held_ended:
                continue
            if self._settles_on_its_ack(a):
                self._guard(a, "turn-end-release", self._return_gate)
            else:
                self._held_ended.add(turn)
        return ended

    def _return_gate(self, a: Attempt) -> None:
        self._release_gate(a, "turn-end")
        self._gate_returned.add((a.id, a.turns))

    def _release_ended_pass(self, fresh: bool) -> None:
        """Between the steps of a tick and between the units of its long loops: a turn that ended
        since the tick's settle step gives its reservation back now (``_release_ended``), not at
        the start of the next tick; a lane's tick took up to 25 minutes. The turn itself is settled
        by the next tick's settle step, as before: its card is never resumed or restarted in the
        tick its turn ended in (a turn the watchdog or the turn limit cut off included), and the
        steps and loops that follow see the attempt as it was. ``fresh``: between steps, where an
        ended turn whose release the settle step must decide is read again. Nothing before this
        tick's own settle step (``_settle_armed``): the refresh and the release retries come first."""
        if not self._settle_armed or self._release_pass or self._settling or self._ship_pass:
            return
        self._release_pass = True
        try:
            self._release_ended(fresh=fresh)
        finally:
            self._release_pass = False

    def _between_repos(self) -> None:
        """Between the repositories one start leases or restores (``WorkspacePool.between``). The
        passes between the units of the start loop wait for the whole unit, and one start of a lane
        with twelve repositories took up to 14 minutes: a turn that ended meanwhile kept its
        reservation all that time. Only the release pass: a merge wait is not declared inside a start."""
        self._release_ended_pass(fresh=False)
        self._chat_between()

    def _between(self, step: bool = False) -> None:
        """Between the steps of a tick (``step``) and between the units of its long loops."""
        self._release_ended_pass(fresh=step)
        self._ship_due_pass()
        self._chat_between()

    def _chat_between(self) -> None:
        """The standing chat's once-a-minute check, also inside a long tick: checked only as the
        tick's last step, a session that died in a 12-repository start or a 35-minute tick stayed
        down until the tick ended. ``keep_chat`` keeps its own pace (``CHAT_CHECK_SECONDS``); a
        failure here is the chat's, never the step's or the start's."""
        if self.chat is None or self._chat_checking:
            return
        self._chat_checking = True
        try:
            self.keep_chat()
        except Exception as e:                  # noqa: BLE001 - a side check must not abort a start
            self._chat_error = f"chat session check failed: {type(e).__name__}: {str(e)[:160]}"
            log.warning("%s: %s", self.agent.name, self._chat_error)
        finally:
            self._chat_checking = False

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

    def _mention(self, m: dict, desk_fallback: bool = False) -> bool:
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
        for c in ([] if refusal or owner or desk_fallback else self._comments(tid)):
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
        if not ops and not desk_fallback and desk is not None and desk.mention(self, task, m):
            return True
        todo = next((s["id"] for s in self.mesh.statuses(task["project_id"]) if s.get("category") == "todo"), None)
        excerpt = body.strip()[:1500]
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
        log.info("%s: mention by %s on #%s → request #%s", self.agent.name, who, tid[:8],
                 str(created.get("id", ""))[:8])
        return True

    def _cap_observation(self, task_id: str) -> Attempt | None:
        mark = self.store.mark(self.agent.name, task_id, "cap_observation")
        a = self.store.get(mark[0]) if mark and mark[0] else None
        return a if a and a.state == "failed" and a.note.startswith(DAILY_CAP_NOTES) else None

    def _check_cap_event(self, a: Attempt) -> None:
        observed = self._cap_observation(a.task_id)
        if not observed or observed.id != a.id or a.wait.get("cap_wake"):
            return
        task = self._task(a.task_id)
        if not self._still_ours(task, a.mode) or self.store.open_for_task(self.agent.name, a.task_id):
            return
        wait = dict(a.wait)
        if wait.get("kind") not in ("pipeline", "mr", "card"):
            return
        override = self._cap_instruction_override(task, a)
        if override:
            comment_id, author_id, body = override
            wait.pop("cap_override_consumed", None)
            wait.update(cap_wake="project lead explicitly changed instructions",
                        cap_override={"attempt_id": a.id, "comment_id": comment_id, "author_id": author_id,
                                      "body": body})
            self.store.update(a, wait=wait)
            self.store.event(a.id, "cap_override", comment_id)
            return
        # Only the declared event can release the cap: no age re-check, comments,
        # cycles or observation errors. Ordinary static and admission gates still apply.
        check = copy.deepcopy(wait)
        check.update(started=iso(), rechecks=0)
        check.pop("ci_observation", None)
        event = wake_check(self.mesh, self.cats, self.gitlab, task, check, self.agent_id, [], now(),
                           max_wait=dt.timedelta(days=36500), first_recheck=dt.timedelta(days=36500),
                           delivery_reader=lambda key: self._ci_delivered(a.task_id, key))
        met = check.pop("met", False)
        check.pop("settled", None)
        check.pop("recheck_due", None)
        signature = json.dumps([check.get("kind"), check.get("target"), check.get("seen"), event],
                               sort_keys=True)
        if not met and check.get("seen") != wait.get("seen"):
            check.pop("cap_event_signature", None)   # a retry ran again before settling
        if met and event and signature != wait.get("cap_event_signature"):
            check.update(cap_wake=event, cap_event_signature=signature)
            if check.get("ci_observation"):
                check["ci_delivery"] = check.pop("ci_observation")
            self.store.event(a.id, "cap_event", event)
        # Do not move updated_at on every poll: it is also the daily-cap clock.
        check["started"] = wait.get("started", "")
        if check != wait:
            self.store.update(a, wait=check)

    def _cap_instruction_override(self, task: dict, a: Attempt) -> tuple[str, str, str] | None:
        """Only an addressed, fresh instruction from the configured project lead.

        Comment identity and authorship come from Mesh, never from its text or
        metadata. Persisting the receipt with this observation fences replay.
        """
        raw = self.cfg.project_leads.get(task.get("project_id", ""), "")
        if not raw:
            return None
        # The mark belongs to this exact observation generation and never moves
        # when a pipeline's seen state updates the attempt's updated_at.
        mark = self.store.mark(self.agent.name, a.task_id, "cap_observation")
        since = parse_time(mark[1]) if mark and mark[0] == a.id else None
        if since is None:
            return None
        candidates = []
        for c in reversed(self._comments(a.task_id)):
            if (a.wait.get("cap_override_consumed")
                    and c.get("id") == (a.wait.get("cap_override") or {}).get("comment_id")):
                continue
            metadata = c.get("metadata")
            value = metadata.get("runner_cap_override") if isinstance(metadata, dict) else None
            if not isinstance(value, dict) or value != {"attempt_id": a.id, "action": "instructions_changed"}:
                continue
            at = parse_time(c.get("created_at"))
            author = c.get("author_id") or (c.get("author") or {}).get("id")
            try:
                valid_id = str(uuid.UUID(c.get("id"))) == c.get("id")
            except (ValueError, TypeError, AttributeError):
                valid_id = False
            body = c.get("body")
            if (valid_id and author and author != self.agent_id and isinstance(body, str) and body.strip()
                    and len(body) <= 16384
                    and at is not None and since < at <= now()
                    and c.get("author_type") != "system" and not c.get("auto_summary")):
                candidates.append((c["id"], author, body))
        if not candidates:
            return None
        # Fresh directory authorization is needed only for an addressed candidate,
        # never for ordinary observation polling or unrelated comments.
        try:
            agents = self.mesh.workspace_agents(self.me.get("workspace_id", ""))
        except MeshError:
            return None             # no override; the original target can still complete
        matches = [x for x in agents if x.get("id") == raw]
        if not matches:
            matches = [x for x in agents if str(x.get("name") or "").casefold() == raw.casefold()]
        lead = matches[0] if len(matches) == 1 else None
        lead_id = (lead or {}).get("id")
        if not lead_id or lead_id == self.agent_id:
            return None
        return next((c for c in candidates if c[1] == lead_id), None)

    def check_wakes(self) -> None:
        mono = time.monotonic()
        for a in self.store.by_state(self.agent.name, ("failed",)):
            if not a.note.startswith(DAILY_CAP_NOTES):
                continue
            if mono - self._last_wake_check.get(a.id, 0) < self.cfg.wake_poll_seconds:
                continue
            self._last_wake_check[a.id] = mono
            self._guard(a, "cap-event", self._check_cap_event)
        self._retry_wait_resolves()
        self._scan_receipts()
        self._scan_gmail()
        self._scan_lifecycle()
        self._scan_recovery()
        self._scan_stall()
        waiting = self.store.by_state(self.agent.name, ("waiting",))
        for key in [k for k, j in self._merge_jobs.items()
                    if j["result"] is not None and k not in {w.id for w in waiting}]:
            del self._merge_jobs[key]              # a finished run of a wait that is gone
        for a in waiting:
            if mono - self._last_wake_check.get(a.id, 0) < self.cfg.wake_poll_seconds:
                continue
            self._last_wake_check[a.id] = mono
            progress.beat()
            self._between()                        # a long wake loop holds neither a reservation nor a hand-back
            self._guard(a, "wake", self._wake_budgeted)
            current = self.store.get(a.id)
            if current and current.state == "waiting":
                self._guard(current, "workspace-suspend", self._suspend_waiting)
        # Storage maintenance must not depend on admission: pause, memory,
        # capacity, auth or checkout holds can bypass _resume_one entirely.
        # The existing helper reads ownership only after its opt-in hold timer.
        for a in self.store.by_state(self.agent.name, ("ready",)):
            if mono - self._last_wake_check.get(a.id, 0) < self.cfg.wake_poll_seconds:
                continue
            self._last_wake_check[a.id] = mono
            self._guard(a, "ready-workspace-suspend", self._suspend_held_ready)

    def _suspend_waiting(self, a: Attempt, *, requested: bool = False) -> None:
        # This pending delivery is bound to the verified restored paths. A
        # second checkpoint generation before its ACK would erase that binding.
        if "unsent_scope_recovery" in (a.wait or {}):
            return
        if self._maintenance_held(a):
            return
        own = self.agent.workspace_wait_release_minutes
        threshold = self.cfg.workspace_wait_release_minutes if own is None else own
        started = parse_time(a.wait.get("started")) or parse_time(a.updated_at)
        if not requested and self._umbrella_waits(a):
            requested = True                # an umbrella sleeps on its children: no lease, no delay
        if not requested and (threshold <= 0 or not started or now() - started < dt.timedelta(minutes=threshold)):
            return
        if not requested and not self._wait_frees_workspace(a.wait, threshold):
            return
        # POSIX does not reuse a pid while a process group with that id exists. A live process
        # with this pid and a start time other than the stored stamp therefore means the
        # attempt's original group is gone. Without a stamp the answer stays conservative.
        proc = self.procs.get(a.id)
        if proc is not None:
            proc.poll()
        if group_alive(a.pid, a.stamp):
            raise WorkspaceError("checkpoint: writer group still alive; lease retained")
        rows = self.pool._checkpoint_rows(a.id)
        if rows and all(r["phase"] == "released" for r in rows) and not self.pool.leased_to(a.id):
            return
        self._suspend_workspaces(a, "wait")
        if self.pool._checkpoint_rows(a.id):
            self.store.event(a.id, "workspace_suspended", "verified durable snapshot; leases returned")

    def _suspend_metadata(self, a: Attempt) -> dict:
        """What a checkpoint manifest records about the attempt it suspends. ``task`` names
        the card in the slim fallback log line."""
        return {"session_id": a.session_id, "harness": a.harness, "task": a.task_id,
                "checkpoint_generation": workspace_requests.generation(a),
                "cwd": str(self.agent.profile_dir), "workspaces": a.workspaces, "wait": a.wait}

    def _umbrella_waits(self, a: Attempt) -> bool:
        """A parent task with open children waiting on something other than CI: it only resumes
        when a child changes or someone writes (see ``_family_hold``), so it keeps no worktree
        lease meanwhile. Unreadable children are uncertainty: the lease stays."""
        if a.mode != "work" or not a.wait.get("kind") or not a.workspaces:
            return False
        if not self._wait_frees_workspace(a.wait, 0):      # CI waits and unknown deadlines keep the tree
            return False
        if self.pool.leased_to(a.id) == []:
            return False                    # nothing left to give back
        try:
            task = self._task(a.task_id)
            if not int(task.get("subtask_count") or 0):
                return False
            return any(self.cats.category(k) in OPEN_CHILD for k in self.mesh.subtasks(a.task_id))
        except MeshError:
            return False

    @staticmethod
    def _wait_frees_workspace(wait: dict, threshold_minutes: float) -> bool:
        """Only waits that do not need the working copy soon give the slot back.

        pipeline waits, and mr waits that watch CI (``ci_change``), resume right after CI and
        edit the same tree, so they keep it. A ``merge`` wait is driven by the runner's own gate
        (run from ``merge_command_cwd``, never in the task tree) and an ``mr`` wait on the
        ``merged`` contract only watches the MR state, so both give the slot back; an ``mr`` wait
        with no readable contract keeps it (uncertainty is never permission to release).
        A time wait that ends within the threshold would just re-lease at once;
        one with a missing or unreadable deadline keeps the slot too.
        """
        kind = wait.get("kind")
        if kind == "pipeline":
            return False
        if kind == "mr":
            contract = wait.get("mr_state")
            # the same contract typed_event accepts; anything else is uncertainty, kept
            if (wait.get("ci_change") or not isinstance(contract, dict)
                    or contract.get("predicate") != "merged" or contract.get("state") != "opened"):
                return False
        if wait.get("kind") == "time":
            until = parse_time(wait.get("until"))
            # An unknown remainder is uncertainty, never permission to release.
            if until is None or until - now() < dt.timedelta(minutes=threshold_minutes):
                return False
        return True

    def _suspend_held_ready(self, a: Attempt) -> None:
        """Apply the existing opt-in release policy to an admission-held ready attempt.

        Keep readiness and the original WAIT intact. The hold clock belongs to
        this exact attempt and survives restart; checkout bookkeeping must not
        restart it on every refused admission.
        """
        own = self.agent.workspace_wait_release_minutes
        threshold = self.cfg.workspace_wait_release_minutes if own is None else own
        if (threshold <= 0 or a.state != "ready" or not self.pool.leased_to(a.id)
                or self._maintenance_held(a)):
            return
        key = "workspace_ready_hold"
        saved = self.store.mark(a.agent, a.task_id, key)
        try:
            value = json.loads(saved[0]) if saved else {}
        except (ValueError, TypeError):
            value = {}
        started = parse_time(value.get("since")) if isinstance(value, dict) and value.get("attempt") == a.id else None
        if started is None:
            self.store.mark(a.agent, a.task_id, key, json.dumps({"attempt": a.id, "since": iso()}))
            return
        if now() - started < dt.timedelta(minutes=threshold):
            return
        # A hold never grants ownership. Re-read immediately before capture;
        # unknown ownership retains the source rather than releasing it.
        if not self._still_ours(self._task(a.task_id), a.mode):
            return
        self._suspend_waiting(a, requested=True)

    ADMISSION_NOTICE = "repo_admission_notice"

    def _admission_drift(self, repo_name: str) -> "tuple[str, RepoSpec | None]":
        """Fresh canonical config vs. the one this process runs. Only the requested repo may differ;
        credentials are not compared (rotation is not drift)."""
        if self.cfg.source is None:
            return "no config source", None
        try:
            fresh = config_mod.load(self.cfg.source)
        except Exception:
            return "config unreadable", None

        def plain(agent):
            # Names always count; values only for non-credential variables (PATH etc. are config).
            def scrub(values):
                return {k: ("" if re.search(r"KEY|TOKEN|SECRET|PASS|AUTH|CRED", k, re.I) else v)
                        for k, v in (values or {}).items()}
            env = scrub(agent.declared_env)
            return dataclasses.replace(agent, repos=[], env=env, declared_env=env,
                                       inline_env=scrub(agent.inline_env), key="")

        def top(cfg):
            skip = {f.name for f in dataclasses.fields(cfg) if any(w in f.name for w in ("token", "secret", "key", "auth", "credential"))}
            return dataclasses.replace(cfg, agents=[], **{n: "" for n in skip})

        if top(fresh) != top(self.cfg):
            return "runner config drift", None
        mine = {x.name: x for x in self.cfg.agents}
        theirs = {x.name: x for x in fresh.agents}
        if mine.keys() != theirs.keys() or any(plain(mine[n]) != plain(theirs[n]) for n in mine):
            return "agent config drift", None
        for n in mine:
            if n != self.agent.name and mine[n].repos != theirs[n].repos:
                return "agent config drift", None
        have = [r for r in self.agent.repos if r.name != repo_name]
        want = [r for r in theirs[self.agent.name].repos if r.name != repo_name]
        if have != want:
            return "repository config drift", None
        specs = self.access.lane_repos(theirs[self.agent.name].repos, fresh.host_repositories)
        spec = next((r for r in specs if r.name == repo_name), None)
        return ("" if spec else "repository not configured"), spec

    def _admission_journal_unsafe(self, a: Attempt, repo: "str | set[str]") -> bool:
        """True unless the attempt has no checkpoint journal, or only the restored ``active`` one.

        An ordinary suspend -> restore -> resume leaves one ``active`` row per repository whose
        target is the live lease. That journal is verified and read-only until the next suspend,
        which replaces it and journals any added repo afresh, so adding a repo beside it is safe.
        Any other phase, a row without its live lease, a duplicate, a row for a requested repo
        or a lease outside the journal (other than a requested repo's own) stays refused.
        ``repo`` is one name or the set of names being added together."""
        adding = {repo} if isinstance(repo, str) else set(repo)
        rows = self.pool._checkpoint_rows(a.id)
        if not rows:
            return False
        names = [r['repo'] for r in rows]
        if len(set(names)) != len(names) or adding & set(names):
            return True
        leased = {r['path']: r['pool'].split('/', 1)[1] for r in self.pool.rows()
                  if r['attempt'] == a.id and r['state'] == 'leased'}
        for r in rows:
            if (r['phase'] != 'active' or r['target'] not in a.workspaces
                    or leased.get(r['target']) != r['repo']):
                return True
        return {n for p, n in leased.items() if n not in adding} != set(names)

    def _repo_admission_request(self, request: dict) -> str | dict:
        """Attach one newly configured repo to a waiting attempt. Existing leases, session and
        checkpoint are untouched; intent mark + lease + commit make a crash at any point retryable."""
        a = self.store.get(request['attempt'])
        if (a is None or a.agent != self.agent.name or a.task_id != request['task']
                or a.state != 'waiting'):
            return 'rejected_identity_or_state'
        if workspace_requests.generation(a) != request['generation']:
            return 'rejected_wait_generation'
        if self._maintenance_held(a):
            return 'rejected_maintenance_hold'
        repo = request['repo']
        key = f'repo_admission:{a.id}:{repo}'      # per attempt+repo: a new request id adopts a crashed one's lease
        stage = 'validate'
        try:
            saved = self.store.mark(a.agent, a.task_id, key)
            journal = json.loads(saved[0]) if saved and saved[0] else None
            finished = bool(journal and journal.get('phase') == 'done')
            if journal is None and request['expires'] <= int(time.time()):
                return 'expired'
            if a.pid and group_alive(a.pid, a.stamp):
                return 'rejected_active_writer'
            if self._admission_journal_unsafe(a, repo):
                return 'rejected_checkpointed'
            if not a.workspaces:
                return 'rejected_no_workspaces'
            if not self._still_ours(self._task(a.task_id), a.mode):
                return 'rejected_ownership'
            reason, spec = self._admission_drift(repo)
            if reason:
                return 'rejected_config'
            if self.access.mesh and not any(
                    s.name == repo and repo_admission.spec_digest(s) == repo_admission.spec_digest(spec)
                    for s in self.lane_repos):
                return 'rejected_config'          # under Mesh access a config entry alone grants nothing
            if repo_admission.spec_digest(spec) != request['spec']:
                return 'rejected_spec_mismatch'
            pool_name = self.pool._pool(repo)
            rows = [r for r in self.pool.rows() if r['attempt'] == a.id]
            target = [r for r in rows if r['pool'] == pool_name]
            others = [r for r in rows if r['pool'] != pool_name]
            if target and all(r['path'] in a.workspaces for r in target):
                # Idempotent success only for a consistent inventory: every lease still ours.
                if any(r['state'] != 'leased' for r in rows) or sorted(r['path'] for r in rows) != sorted(a.workspaces):
                    return 'rejected_foreign_lease'
                return 'admitted' if finished else 'already_admitted'
            if finished:
                return 'rejected_foreign_lease'      # journal says attached, leases/workspaces disagree
            if (any(r['state'] != 'leased' for r in rows) or len(target) > 1
                    or sorted(r['path'] for r in others) != sorted(a.workspaces)
                    or (target and journal is None)):
                return 'rejected_foreign_lease'
            registered = repo not in self.pool.repos
            if registered:
                if any(r.name == repo for r in self.agent.repos):
                    return 'rejected_config'
                if self.pool.disk_hold():
                    return 'rejected_disk'
                self.pool.repos[repo] = spec
                if self.pool.full(repo):
                    del self.pool.repos[repo]
                    return 'rejected_pool_full'
            if journal is None:
                self.store.mark(a.agent, a.task_id, key, json.dumps({'phase': 'intent', 'attempt': a.id, 'repo': repo}))
            stage = 'lease'
            try:
                path = str(target[0]['path']) if target else str(self.pool.lease(a.id, repo))
            except Exception:
                if not any(r['attempt'] == a.id and r['pool'] == pool_name for r in self.pool.rows()):
                    if registered:
                        self.pool.repos.pop(repo, None)
                    self.store.mark(a.agent, a.task_id, key, '')
                raise
            stage = 'commit'
            if not any(r.name == repo for r in self.agent.repos):
                self.agent.repos.append(spec)
            notice = json.dumps({'attempt': a.id, 'repo': repo, 'path': path})
            if not self.store.update_with_marks(
                    a, {key: json.dumps({'phase': 'done', 'attempt': a.id, 'repo': repo, 'path': path}),
                        self.ADMISSION_NOTICE: notice},
                    expect='waiting', expect_wait=a.wait, workspaces=list(a.workspaces) + [path]):
                return 'failed_preserved'
            self.emit('workspace', a, event=f'repository {repo} admitted')
            return 'admitted'
        except Exception as exc:
            message = str(exc)
            # No traceback or raw subprocess output: both can carry credentials. Mask known
            # credential values before the existing bounded, token/URL-aware error excerpt.
            secrets = [v for k, v in self.env.items()
                       if re.search(r'KEY|TOKEN|SECRET|PASS|AUTH|CRED', k, re.I) and v]
            secrets.append(self.agent.key)
            for value in sorted(set(secrets), key=len, reverse=True):
                if value:
                    message = message.replace(value, '[redacted]')
            error = {'stage': stage, 'type': type(exc).__name__,
                     'message': startup_error_excerpt(message)}
            log.warning('repo admission failed: request=%s attempt=%s repo=%s stage=%s %s: %s; '
                        'existing workspaces and leases preserved', request['request_id'], a.id,
                        repo, stage, error['type'], error['message'])
            return {'status': 'failed_preserved', 'at': int(time.time()), 'error': error}

    def _admission_notice(self, a: Attempt) -> str:
        saved = self.store.mark(a.agent, a.task_id, self.ADMISSION_NOTICE)
        try:
            n = json.loads(saved[0]) if saved and saved[0] else {}
        except ValueError:
            return ""
        if n.get('attempt') != a.id:
            return ""
        added = n.get('added') or [{'repo': n.get('repo'), 'path': n.get('path')}]
        return "".join("\n[runner] Repository " + str(x.get('repo')) + " was added to this task; its leased "
                       "workspace is " + str(x.get('path')) + ". Existing workspaces are unchanged."
                       for x in added if isinstance(x, dict))

    def _admit_lane_repos(self, a: Attempt) -> list[str]:
        """Lease the lane's repositories this resuming attempt does not hold yet; return the new paths.

        An attempt's inventory was fixed at admission: a repository added to the lane later reached
        new attempts only, and every waiting one had to ask an operator for ``admit-workspace-repo``.
        A resume (after a checkpoint restore too: its journal is ``active`` by then) attaches each
        missing ``lane_repos`` entry by that command's path: intent mark, lease, then workspaces,
        done mark and the prompt notice in one commit; a crash between lease and commit leaves the
        intent, and the next resume adopts that lease. Existing leases, the session and the journal
        are untouched. Anything ambiguous (a lease that is not ``leased``, a duplicate, a workspace
        without its lease, a lease outside the inventory without our intent, a journal the admission
        refuses) adds nothing: the attempt resumes with the inventory it has. A full pool or a failed
        lease skips that repository for this turn."""
        if not a.workspaces or len(set(a.workspaces)) != len(a.workspaces):
            return []
        if a.pid and group_alive(a.pid, a.stamp):
            return []                                  # never under a live writer, as the request refuses
        leased: dict[str, str] = {}
        for r in self.pool.rows():
            if r["attempt"] != a.id:
                continue
            name = r["pool"].split("/", 1)[1]
            if r["state"] != "leased" or name in leased:
                return []
            leased[name] = r["path"]
        if not set(a.workspaces) <= set(leased.values()):
            return []
        have = {n for n, p in leased.items() if p in a.workspaces}
        want = [s for s in self.lane_repos if s.name not in have and s.name in self.pool.repos]
        stray = {n for n, p in leased.items() if p not in a.workspaces}
        if not want or stray - {s.name for s in want}:
            return []
        if self._admission_journal_unsafe(a, {s.name for s in want}):
            return []
        added: list[str] = []
        for spec in want:
            repo = spec.name
            key = f"repo_admission:{a.id}:{repo}"     # the key admit-workspace-repo journals under
            saved = self.store.mark(a.agent, a.task_id, key)
            try:
                journal = json.loads(saved[0]) if saved and saved[0] else None
            except ValueError:
                journal = None
            intent = isinstance(journal, dict) and journal.get("phase") == "intent" and journal.get("attempt") == a.id
            if repo in stray:
                if not intent:
                    log.warning("%s: #%s lease of %s outside the attempt's workspaces has no admission intent; "
                                "not adopted", self.agent.name, a.task8, repo)
                    continue
                path = leased[repo]
            else:
                if self.pool.full(repo):
                    log.info("%s: #%s %s is configured for the lane but has no free worktree; added on a later "
                             "resume", self.agent.name, a.task8, repo)
                    continue
                self.store.mark(a.agent, a.task_id, key, json.dumps({"phase": "intent", "attempt": a.id, "repo": repo}))
                try:
                    path = str(self.pool.lease(a.id, repo))
                except (WorkspaceError, OSError, RuntimeError, subprocess.SubprocessError) as exc:
                    if not any(r["attempt"] == a.id and r["pool"] == self.pool._pool(repo) for r in self.pool.rows()):
                        self.store.mark(a.agent, a.task_id, key, "")
                    log.warning("%s: #%s could not lease newly configured %s on resume: %s",
                                self.agent.name, a.task8, repo, exc)
                    continue
            saved = self.store.mark(a.agent, a.task_id, self.ADMISSION_NOTICE)
            try:
                prior = json.loads(saved[0]) if saved and saved[0] else {}
            except ValueError:
                prior = {}
            items = (prior.get("added") or [{"repo": prior.get("repo"), "path": prior.get("path")}]
                     if isinstance(prior, dict) and prior.get("attempt") == a.id else [])
            items = [x for x in items if isinstance(x, dict) and x.get("repo") != repo] + [{"repo": repo, "path": path}]
            notice = json.dumps({"attempt": a.id, "repo": repo, "path": path, "added": items})
            if not self.store.update_with_marks(
                    a, {key: json.dumps({"phase": "done", "attempt": a.id, "repo": repo, "path": path}),
                        self.ADMISSION_NOTICE: notice},
                    expect=a.state, workspaces=list(a.workspaces) + [path]):
                log.warning("%s: #%s attempt changed while %s was attached; intent kept", self.agent.name, a.task8, repo)
                break
            added.append(path)
            self.store.event(a.id, "repo_admitted_on_resume", json.dumps({"repo": repo, "path": path}))
            self.emit("workspace", a, event=f"repository {repo} admitted on resume")
            log.info("%s: #%s repository %s added to the waking attempt: %s", self.agent.name, a.task8, repo, path)
        return added

    def _git_index_request(self, request: dict) -> dict:
        """Issue (or refuse) the one scoped Git-index receipt. The owning tick is the only issuer;
        every refusal changes nothing, and nothing here touches a Git index."""
        gi = git_index_admission

        def no(status: str, reason: str = '') -> dict:
            return gi.receipt(request, status, None, reason)

        a = self.store.get(request['attempt'])
        if (a is None or a.agent != self.agent.name or a.task_id != request['task']
                or a.state not in OPEN):
            return no('rejected_identity_or_state')
        if request['actor'] != self.agent_id:
            return no('rejected_actor')
        if workspace_requests.generation(a) != request['generation']:
            return no('rejected_wait_generation')
        if self._maintenance_held(a):
            return no('rejected_maintenance_hold')
        cfg = self.cfg.git_index_admission
        try:
            policy = gi.load_policy(cfg)
            revoked = gi.load_revocations(cfg)
        except gi.Unverifiable as e:
            # UNKNOWN ends a live grant of this attempt for good: a later readable file must not revive it.
            held = gi.load_grant(self.store.mark(a.agent, a.task_id, gi.GRANT_KEY))
            if held and held['attempt'] == a.id and held['state'] == 'granted':
                held.update(state='ended', ended='unverifiable: ' + str(e)[:100])
                self.store.mark(a.agent, a.task_id, gi.GRANT_KEY, json.dumps(held, sort_keys=True))
            return no('rejected_unverifiable', str(e))
        if request['policy'] != cfg.policy_sha256:
            return no('rejected_policy_pin')
        if bad := gi.mismatch(request, policy):
            return no('rejected_' + bad)
        if policy['revision'] in revoked or request['request_id'] in revoked:
            return no('rejected_revoked')
        now = int(time.time())
        if bad := gi.window(policy, now):
            return no('rejected_' + bad)
        saved = gi.load_grant(self.store.mark(a.agent, a.task_id, gi.GRANT_KEY))
        if request['expires'] <= now:
            # An expired request is never answered with a scope, also on replay. If its own grant was written
            # before the receipt (crash), that grant ends here: a new explicit request is required.
            if saved and saved['request_id'] == request['request_id'] and saved['state'] == 'granted':
                saved.update(state='ended', ended='request expired before its receipt')
                self.store.mark(a.agent, a.task_id, gi.GRANT_KEY, json.dumps(saved, sort_keys=True))
            return no('expired')
        live = bool(saved and saved['attempt'] == a.id and saved['state'] == 'granted'
                    and saved['policy'] == request['policy'])
        if bad := self._git_index_state(a, policy['target_root']):
            # Current state is proven for every answer, a replay included; a live grant that no longer
            # holds ends here, so no receipt and no later prompt keeps reporting it.
            if live:
                saved.update(state='ended', ended=bad)
                self.store.mark(a.agent, a.task_id, gi.GRANT_KEY, json.dumps(saved, sort_keys=True))
            return no(bad)
        if live:
            # Replay after a crash, or a second request while this grant lives: same grant, same expiry.
            same = saved['request_id'] == request['request_id']
            if now < saved['expires']:
                if not same:
                    # An id answered with someone else's grant is used too: it can never issue its own later.
                    gi.ensure(self.store)
                    self.store.db.execute("INSERT OR IGNORE INTO git_index_requests(request_id, task, attempt, "
                                          "issued) VALUES(?,?,?,?)", (request['request_id'], a.task_id, a.id, now))
                return gi.receipt(request, 'granted' if same else 'already_granted', saved)
            if same:
                return no('expired')            # a replay never reports an already-expired scope as granted
        gi.ensure(self.store)
        if self.store.db.execute("SELECT 1 FROM git_index_requests WHERE request_id=?",
                                 (request['request_id'],)).fetchone():
            return no('expired')                # a request id issues at most once, forever: no replay renews it
        grant = gi.new_grant(request, policy, now)
        # Id first: a crash between the two writes leaves an id with no grant (refused on replay, fail
        # closed), never a grant whose id is unrecorded and could be renewed after it expires.
        self.store.db.execute("INSERT OR IGNORE INTO git_index_requests(request_id, task, attempt, issued) "
                              "VALUES(?,?,?,?)", (request['request_id'], a.task_id, a.id, now))
        self.store.mark(a.agent, a.task_id, gi.GRANT_KEY, json.dumps(grant, sort_keys=True))
        self.store.event(a.id, 'git_index_admission_granted', request['request_id'])
        return gi.receipt(request, 'granted', grant)

    def _git_index_state(self, a: Attempt, target_root: str) -> str:
        """'' only while ownership is fresh, no other attempt is open on the task and no lease overlaps the
        target. One proof for issuing, replaying and delivering; Mesh errors are refusals (UNKNOWN)."""
        try:
            ours = self._still_ours(self._task(a.task_id), a.mode)
        except MeshError:
            return 'rejected_ownership_unknown'
        if not ours:
            return 'rejected_ownership'
        if any(o.id != a.id for o in self.store.open_on_task(a.task_id)):
            return 'rejected_conflicting_attempt'
        def canon(path: str) -> str:
            return os.path.realpath(str(path)).rstrip('/') + '/'      # `..` and symlink aliases resolve first
        root = canon(target_root)
        for r in self.pool.rows():
            p = canon(r['path'])
            if r['state'] == 'leased' and (p.startswith(root) or root.startswith(p)):
                return 'rejected_foreign_lease'
        return ''

    def _git_index_notice(self, a: Attempt) -> str:
        """Turn instructions for the grant of THIS attempt, re-proven on every delivery. After the
        grant ends, every later delivery of the attempt says so; nothing permissive survives in the text."""
        gi = git_index_admission
        saved = self.store.mark(a.agent, a.task_id, gi.GRANT_KEY)
        grant = gi.load_grant(saved)
        if not grant or grant.get('attempt') != a.id:
            return ''
        if grant.get('state') == 'ended':
            return gi.ended_instructions(grant, str(grant.get('ended') or 'ended'))
        now = int(time.time())
        why = gi.current_problem(grant, self.cfg.git_index_admission, a.id, now)
        if not why:
            why = self._git_index_state(a, grant['target_root']).replace('rejected_', '').replace('_', ' ')
        if not why:
            return gi.instructions(grant)
        grant.update(state='ended', notified=True, ended=why)
        self.store.mark(a.agent, a.task_id, gi.GRANT_KEY, json.dumps(grant, sort_keys=True))
        return gi.ended_instructions(grant, why)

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
        if not self._still_ours(self._task(a.task_id), a.mode):
            return done('rejected_ownership', 'none')
        # The lock every capture, restore, lease and free of this repository takes: while it is held no
        # operation is in flight (also none that has not yet written its journal), and the hold row
        # committed under it is seen by the next one, which checks the barrier after acquiring it.
        lock = maintenance_lock(repo.base)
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

    def _workspace_request(self, request: dict) -> str:
        a = self.store.get(request['attempt'])
        if (a is None or a.agent != self.agent.name or a.task_id != request['task']
                or a.state != 'waiting'):
            return 'rejected_identity_or_state'
        if workspace_requests.generation(a) != request['generation']:
            return 'rejected_wait_generation'
        if self._maintenance_held(a):
            return 'rejected_maintenance_hold'
        try:
            rows = self.pool._checkpoint_rows(a.id)
            leases = self.pool.leased_to(a.id)
            if rows and all(row['phase'] == 'released' for row in rows) and not leases:
                return 'suspended'  # crash after release, before receipt (even past TTL)
            if request['expires'] <= int(time.time()):
                return 'expired'
            if not leases:
                return 'rejected_no_lease'
            # A request releases storage only, never the task's hold or checkout.
            task = self._task(a.task_id)
            if not self._still_ours(task, a.mode):
                return 'rejected_ownership'
            if request['expires'] <= int(time.time()):
                return 'expired'
            self._suspend_waiting(a, requested=True)
            return 'suspended' if not self.pool.leased_to(a.id) else 'rejected_no_release'
        except Exception:
            # Keep receipts allowlisted: exception strings may contain paths or
            # external response bodies. Existing checkpoint journal is the proof.
            log.warning('workspace request failed for attempt %s; inspect checkpoint journal', a.id)
            return 'failed_preserved'

    def _receipt_registration(self, a: Attempt, outcome: Outcome) -> dict | None:
        """The live, undelivered registration this card's ``WAIT receipt:`` may bind to, else None."""
        if not self.cfg.receipt_wait_v1 or a.mode != "work" or outcome.target != a.task8:
            return None
        try:
            reg = receipt_wait.registration(self.store, a.agent, a.task_id)
        except ValueError:
            return None
        if (reg is None or reg["state"] != "armed" or reg["owner_id"] != self.agent_id
                or receipt_wait.delivered(self.store, a.agent, a.task_id, reg["reg_id"])):
            return None
        return reg

    def _scan_receipts(self) -> None:
        """Advance every armed receipt registration of this agent, waiting or not: a receipt that
        lands between arming and the source's declaration stays pending, never lost."""
        if not self.cfg.receipt_wait_v1:
            return
        for task_id in self.store.marked(self.agent.name, receipt_wait.REG_KEY):
            try:
                receipt_wait.scan(self.store, self.agent.name, task_id)
            except Exception as e:             # noqa: BLE001 - an observer fault must not stop the lane
                log.warning("%s: receipt scan failed: %s", self.agent.name, type(e).__name__)

    def _wake_receipt(self, a: Attempt, task: dict) -> None:
        """Wake on pending receipt evidence of the exact registration this wait declared. The
        ready transition and the one-shot delivered mark commit together; ready + wake text is the
        outbox, so an admission refusal or a crash keeps the event and a repeat cannot add one."""
        if not self.cfg.receipt_wait_v1 or a.mode != "work":
            return
        try:
            reg = receipt_wait.registration(self.store, a.agent, a.task_id)
        except ValueError:
            return
        if (reg is None or reg["state"] != "armed" or reg["owner_id"] != self.agent_id
                or reg["reg_id"] != a.wait.get("receipt_reg") or a.wait.get("target") != a.task8):
            return                              # another generation or owner: never wakes this attempt
        reg_id = reg["reg_id"]
        evidence = receipt_wait.scan(self.store, a.agent, a.task_id)
        if (not evidence or evidence.get("reg_id") != reg_id
                or receipt_wait.delivered(self.store, a.agent, a.task_id, reg_id)):
            return
        # validate() runs after the delivered mark is written in the same transaction: it only
        # re-reads that the evidence and this registration are still the ones being delivered
        still = lambda: (receipt_wait.pending(self.store, a.agent, a.task_id, reg_id) is not None  # noqa: E731
                         and receipt_wait.registration(self.store, a.agent, a.task_id)["state"] == "armed")
        event = receipt_wait.event_text(evidence)
        if self.life.to_ready(a, marks={receipt_wait.DELIVERED_KEY: reg_id, "met_wake": a.id},
                              expect="waiting", expect_wait=a.wait, validate=still,
                              wake_text=prompts.wake_prompt(task, event)):
            self.emit("wake", a, event="receipt delivered")

    def _gmail_reader(self):
        reader = getattr(self, "_gmail_reader_obj", None)
        if reader is None and self.cfg.gmail_watch_reader:
            reader = self._gmail_reader_obj = gmail_watch.SubprocessReader(
                list(self.cfg.gmail_watch_reader), self.cfg.gmail_watch_timeout_seconds)
        return reader

    def _gmail_registration(self, a: Attempt, outcome: Outcome) -> dict | None:
        """The registration this card's ``WAIT gmail:`` may bind to: this lane resumes it, this card
        observes it, and it is still active (or fired with its wake not yet delivered, so a message
        that lands between registration and the declaration is kept, not lost). Else None."""
        if not self.cfg.gmail_watch_v1 or a.mode != "work":
            return None
        rows = [r for r in gmail_watch.registrations_of(self.store, self.agent_id, ("active", "fired"))
                if r["id"] == outcome.target]
        if not rows or rows[0]["observer_task"] != a.task_id:
            return None
        if rows[0]["state"] == "fired" and not gmail_watch.pending(self.store.db, rows[0]["id"], "wake"):
            return None
        return rows[0]

    def _scan_gmail(self) -> None:
        """Advance this lane's active registrations on their own schedule (never an agent turn) and
        deliver pending comments. An observer fault must not stop the lane. With gmail in
        ``service_processes`` this is the gmail process's work: the lane spawns no reader (a read may
        take ``gmail_watch_timeout_seconds``) and only wakes on the rows that process writes."""
        if not self.cfg.gmail_watch_v1 or "gmail" in getattr(self.cfg, "service_processes", ()):
            return
        reader = self._gmail_reader()
        if reader is None:
            return
        busy = getattr(self, "_gmail_inflight", None)
        if busy is None:
            busy = self._gmail_inflight = set()   # one read per registration at a time; empty after a restart
        gmail_watch.scan(self.store, reader, self.mesh, self.agent_id, self.cfg.gmail_watch_interval_seconds, busy,
                         lambda reg, cls: self.emit("gmail_alert", None, registration=reg, error_class=cls),
                         self.agent.name)

    def _wake_gmail(self, a: Attempt, task: dict) -> None:
        """Wake on the pending wake row of the exact registration this wait declared. The ready
        transition and the outbox ack commit together: an admission refusal or a crash keeps the
        row pending, and a repeat cannot add a second wake."""
        if not self.cfg.gmail_watch_v1 or a.mode != "work":
            return
        reg_id = a.wait.get("gmail_reg")
        rows = [r for r in gmail_watch.registrations_of(self.store, self.agent_id) if r["id"] == reg_id]
        if not rows or rows[0]["observer_task"] != a.task_id:
            return
        found = gmail_watch.wake_text(self.store, reg_id)
        if found is None:
            return
        key, event = found

        def ack_if_pending() -> bool:           # runs inside the delivery transaction
            if not any(w["idempotency_key"] == key for w in gmail_watch.pending(self.store.db, reg_id, "wake")):
                return False
            gmail_watch.ack(self.store.db, key)
            return True
        if self.life.to_ready(a, marks={"gmail_delivered": key, "met_wake": a.id}, expect="waiting",
                              expect_wait=a.wait, validate=ack_if_pending,
                              wake_text=prompts.wake_prompt(task, event)):
            self.emit("wake", a, event="gmail delivered")

    def _wake_registered_on_address(self, a: Attempt, task: dict) -> None:
        """A comment on the waiting card whose line opens with ``@<this lane>`` wakes a registered
        observer wait (gmail, receipt, lifecycle, recovery). That address is the one way to
        reach a card's owner on its own card (a request card is filed only for someone else's card),
        and these waits otherwise end on their registration's event alone: a lead's two questions on a
        card waiting ``gmail:`` slept for days. Only the address wakes: a remark naming the
        lane inside a sentence, the lane's own note or a runner note does not. The registration is not
        touched: its event stays pending if it lands meanwhile, and the same wait declared again binds
        to it. Stall, queue and native waits keep their own predicate only (see their modules)."""
        if a.mode != "work" or a.state != "waiting":
            return
        since = parse_time(a.wait.get("since")) or parse_time(a.wait.get("started"))
        if since is None:
            return
        handles = self.own_handles
        found = [c for c in foreign_comments(self.mesh.comments(a.task_id), self.agent_id, since)
                 if any(addressed(c.get("body") or "", h) for h in handles)]
        if not found:
            return
        c = found[-1]
        who = c.get("author_name") or (c.get("author") or {}).get("name") or "someone"
        kind, target = str(a.wait.get("kind") or ""), str(a.wait.get("target") or "")
        again = (f"wait_for on=registered registration={kind} registration_ref={target}"
                 if kind == "gmail" else f"wait_for on=registered registration={kind}")
        event = (f"{who} commented: {(c.get('body') or '')[:300]}\n"
                 f"Your `{kind}:{target}` wait was not ended by its event: its registration is kept as it was. "
                 f"Answer on this card, then declare the same wait again with `{again}`.")
        expected = copy.deepcopy(a.wait)
        wait = copy.deepcopy(expected)
        self.effects.on_end(a, wait, f"woken: {event[:120]}")
        if self.life.to_ready(a, marks={}, expect="waiting", expect_wait=expected, wait=wait,
                              wake_text=prompts.wake_prompt(task, event)):
            self.emit("wake", a, event=event[:200], addressed=True)
            log.info("%s: #%s woke on an address on its %s wait: %s", self.agent.name, a.task8, kind,
                     str(c.get("id") or "")[:8])

    def _recovery_registration(self, a: Attempt, outcome: Outcome) -> dict | None:
        """The live, undelivered registration this card's ``WAIT recovery:`` may bind to, else None."""
        if a.mode != "work" or outcome.target != a.task8:
            return None
        try:
            reg = recovery_wait.registration(self.store, a.agent, a.task_id)
        except ValueError:
            return None
        if (reg is None or reg["state"] != "armed" or reg["owner_id"] != self.agent_id
                or recovery_wait.delivered(self.store, a.agent, a.task_id, reg["reg_id"])):
            return None
        return reg

    def _scan_recovery(self) -> None:
        """Reconcile every armed recovery registration of this agent with the actual Mesh cards,
        waiting or not: a recovery card created before arming, or finished before the source
        declares its wait, stays pending, never lost. Throttled to the wake poll interval."""
        mono = time.monotonic()
        if mono - getattr(self, "_last_recovery_scan", -1e9) < self.cfg.wake_poll_seconds:
            return
        self._last_recovery_scan = mono
        for task_id in self.store.marked(self.agent.name, recovery_wait.REG_KEY):
            try:
                recovery_wait.scan(self.store, self.agent.name, task_id, self.mesh, self.cats.category)
            except Exception as e:             # noqa: BLE001 - an observer fault must not stop the lane
                log.warning("%s: recovery scan failed: %s", self.agent.name, type(e).__name__)

    def _wake_recovery(self, a: Attempt, task: dict) -> None:
        """Wake on pending evidence of the exact registration this wait declared; ready + wake
        text + one-shot delivered mark commit together (same outbox as the receipt wait)."""
        if a.mode != "work":
            return
        try:
            reg = recovery_wait.registration(self.store, a.agent, a.task_id)
        except ValueError:
            return
        # an authorized supersede is bound to the generation this attempt declared; a re-arm that
        # already created a newer generation must not strand it
        declared = a.wait.get("recovery_reg")
        sup = recovery_wait.superseded(self.store, a.agent, a.task_id, declared) if declared else None
        if (sup and a.wait.get("target") == a.task8
                and not recovery_wait.delivered(self.store, a.agent, a.task_id, declared)):
            self._wake_superseded(a, task, declared, sup)
            return
        if (reg is None or reg["state"] != "armed" or reg["owner_id"] != self.agent_id
                or reg["reg_id"] != a.wait.get("recovery_reg") or a.wait.get("target") != a.task8):
            return                              # another generation or owner: never wakes this attempt
        reg_id = reg["reg_id"]
        try:
            evidence = recovery_wait.scan(self.store, a.agent, a.task_id, self.mesh, self.cats.category)
        except Exception as e:                  # noqa: BLE001 - retry next tick
            log.warning("%s: recovery wake scan failed: %s", a.agent, type(e).__name__)
            return
        if (not evidence or evidence.get("reg_id") != reg_id
                or recovery_wait.delivered(self.store, a.agent, a.task_id, reg_id)):
            return
        def still() -> bool:
            try:
                cur = recovery_wait.registration(self.store, a.agent, a.task_id)
            except ValueError:
                return False
            return (cur is not None and cur["state"] == "armed" and cur["reg_id"] == reg_id
                    and cur["owner_id"] == self.agent_id
                    and recovery_wait.pending(self.store, a.agent, a.task_id, reg_id) is not None)
        event = recovery_wait.event_text(evidence)
        if self.life.to_ready(a, marks={recovery_wait.DELIVERED_KEY: reg_id, "met_wake": a.id},
                              expect="waiting", expect_wait=a.wait, validate=still,
                              wake_text=prompts.wake_prompt(task, event)):
            self.emit("wake", a, event="recovery delivered")

    def _wake_superseded(self, a: Attempt, task: dict, reg_id: str, sup: dict) -> None:
        """An authorized supersede of exactly this generation releases the waiting attempt once
        (same one-shot delivered mark as a real recovery); the gate itself is not satisfied."""
        def still() -> bool:
            return recovery_wait.superseded(self.store, a.agent, a.task_id, reg_id) is not None
        if self.life.to_ready(a, marks={recovery_wait.DELIVERED_KEY: reg_id, "met_wake": a.id},
                              expect="waiting", expect_wait=a.wait, validate=still,
                              wake_text=prompts.wake_prompt(task, recovery_wait.supersede_text(sup))):
            self.emit("wake", a, event="recovery gate superseded")

    def _stall_registration(self, a: Attempt, outcome: Outcome) -> dict | None:
        """The live, undelivered registration this card's ``WAIT stall:`` may bind to, else None."""
        if a.mode != "work" or outcome.target != a.task8:
            return None
        try:
            reg = stall_wait.registration(self.store, a.agent, a.task_id)
        except ValueError:
            return None
        if (reg is None or reg["state"] != "armed" or reg["owner_id"] != self.agent_id
                or stall_wait.delivered(self.store, a.agent, a.task_id, reg["reg_id"])):
            return None
        return reg

    def _stall_consumed_by_next(self, a: Attempt) -> None:
        """The turn ended with the agent's own ``continue_next`` (``_read_outcome``): the session continues
        now and has the stall result in its comments. That
        delivers the evidence, so the one-shot mark is written here and a later ``WAIT stall:`` of
        the same registration cannot wake a second time on the same event."""
        if a.mode != "work":
            return
        try:
            reg = stall_wait.registration(self.store, a.agent, a.task_id)
            if (reg is None or reg["state"] != "armed" or reg["owner_id"] != self.agent_id
                    or stall_wait.delivered(self.store, a.agent, a.task_id, reg["reg_id"])):
                return
            if stall_wait.scan(self.store, a.agent, a.task_id, self.mesh):
                self.store.mark(a.agent, a.task_id, stall_wait.DELIVERED_KEY, reg["reg_id"])
        except Exception as e:                  # noqa: BLE001 - fail closed: the wait stays declarable
            log.warning("%s: stall next-consume failed: %s", a.agent, type(e).__name__)

    def _scan_stall(self) -> None:
        """Read every armed stall registration of this agent, waiting or not: a result that lands
        between arming and the source's declaration stays pending, never lost."""
        mono = time.monotonic()
        if mono - getattr(self, "_last_stall_scan", -1e9) < self.cfg.wake_poll_seconds:
            return
        self._last_stall_scan = mono
        for task_id in self.store.marked(self.agent.name, stall_wait.REG_KEY):
            try:
                stall_wait.scan(self.store, self.agent.name, task_id, self.mesh)
            except Exception as e:             # noqa: BLE001 - an observer fault must not stop the lane
                log.warning("%s: stall scan failed: %s", self.agent.name, type(e).__name__)

    def _wake_stall(self, a: Attempt, task: dict) -> None:
        """Wake on pending evidence of the exact registration this wait declared; ready + wake
        text + one-shot delivered mark commit together (same outbox as the other event waits)."""
        if a.mode != "work":
            return
        try:
            reg = stall_wait.registration(self.store, a.agent, a.task_id)
        except ValueError:
            return
        if (reg is None or reg["state"] != "armed" or reg["owner_id"] != self.agent_id
                or reg["reg_id"] != a.wait.get("stall_reg") or a.wait.get("target") != a.task8):
            return                              # another generation or owner: never wakes this attempt
        reg_id = reg["reg_id"]
        try:
            evidence = stall_wait.scan(self.store, a.agent, a.task_id, self.mesh)
        except Exception as e:                  # noqa: BLE001 - retry next tick, fail closed
            log.warning("%s: stall wake scan failed: %s", a.agent, type(e).__name__)
            return
        if (not evidence or evidence.get("reg_id") != reg_id
                or stall_wait.delivered(self.store, a.agent, a.task_id, reg_id)):
            return
        def still() -> bool:
            try:
                cur = stall_wait.registration(self.store, a.agent, a.task_id)
            except ValueError:
                return False
            return (cur is not None and cur["state"] == "armed" and cur["reg_id"] == reg_id
                    and cur["owner_id"] == self.agent_id
                    and stall_wait.pending(self.store, a.agent, a.task_id, reg_id) is not None)
        event = stall_wait.event_text(evidence)
        if self.life.to_ready(a, marks={stall_wait.DELIVERED_KEY: reg_id, "met_wake": a.id},
                              expect="waiting", expect_wait=a.wait, validate=still,
                              wake_text=prompts.wake_prompt(task, event)):
            self.emit("wake", a, event="stall delivered")

    def _lifecycle_registration(self, a: Attempt, outcome: Outcome) -> dict | None:
        """The live, undelivered registration this card's ``WAIT lifecycle:`` may bind to, else None."""
        if a.mode != "work" or outcome.target != a.task8:
            return None
        try:
            reg = lifecycle_wait.registration(self.store, a.agent, a.task_id)
        except ValueError:
            return None
        if (reg is None or reg["state"] != "armed" or reg["owner_id"] != self.agent_id
                or lifecycle_wait.delivered(self.store, a.agent, a.task_id, reg["reg_id"])):
            return None
        return reg

    def _scan_lifecycle(self) -> None:
        """Advance every armed lifecycle registration of this agent, waiting or not: an event
        between arming and the declaration stays pending, never lost."""
        for task_id in self.store.marked(self.agent.name, lifecycle_wait.REG_KEY):
            try:
                lifecycle_wait.scan(self.store, self.agent.name, task_id)
            except Exception as e:             # noqa: BLE001 - an observer fault must not stop the lane
                log.warning("%s: lifecycle scan failed: %s", self.agent.name, type(e).__name__)

    def _wake_lifecycle(self, a: Attempt, task: dict) -> None:
        """Wake on pending evidence of the exact registration this wait declared; ready + wake
        text + one-shot delivered mark commit together (same outbox as the receipt wait)."""
        if a.mode != "work":
            return
        try:
            reg = lifecycle_wait.registration(self.store, a.agent, a.task_id)
        except ValueError:
            return
        if (reg is None or reg["state"] != "armed" or reg["owner_id"] != self.agent_id
                or reg["reg_id"] != a.wait.get("lifecycle_reg") or a.wait.get("target") != a.task8):
            return                              # another generation or owner: never wakes this attempt
        reg_id = reg["reg_id"]
        evidence = lifecycle_wait.scan(self.store, a.agent, a.task_id)
        if (not evidence or evidence.get("reg_id") != reg_id
                or lifecycle_wait.delivered(self.store, a.agent, a.task_id, reg_id)):
            return
        def still() -> bool:
            # Same transaction as the wake: the registration must still be this generation and owner.
            try:
                cur = lifecycle_wait.registration(self.store, a.agent, a.task_id)
            except ValueError:
                return False
            return (cur is not None and cur["state"] == "armed" and cur["reg_id"] == reg_id
                    and cur["owner_id"] == self.agent_id
                    and lifecycle_wait.pending(self.store, a.agent, a.task_id, reg_id) is not None)
        event = lifecycle_wait.event_text(evidence)
        if self.life.to_ready(a, marks={lifecycle_wait.DELIVERED_KEY: reg_id, "met_wake": a.id},
                              expect="waiting", expect_wait=a.wait, validate=still,
                              wake_text=prompts.wake_prompt(task, event)):
            self.emit("wake", a, event="lifecycle delivered")

    def _wake_queue(self, a: Attempt, task: dict) -> None:
        # Queue demand never falls through to age/recheck/error-budget wakes.
        if a.mode != "work":
            return
        current_time = time.time()
        try:
            req = queue_wait.request(a.wait.get("queue_request"))
        except (ValueError, TypeError, KeyError):
            return
        if req["task_id"] != a.task_id:
            return
        pending = queue_wait.pending(self.store, a, req, self.agent_id)
        if pending is None or not queue_wait.stamp(current_time):
            return
        if current_time < pending["clock_watermark"]:
            return
        labels = task.get("labels")
        if (task.get("id") == a.task_id and self._still_ours(task, a.mode)
                and task.get("assignee_id") == self.agent_id
                and isinstance(labels, list) and all(isinstance(label, str) for label in labels)
                and "fleet-starvation-wake" not in labels):
            # Explicit public withdrawal, not evidence of queue recovery. Unknown
            # task/label shapes and a human/not-before hold cannot grant continuation.
            if (task.get("human_gate") is not False or task.get("completion_signal")
                    or task.get("checked_out_by") not in (None, "", self.agent_id)
                    or task.get("delegation_level") == "supervised"
                    or queue_wait.held(labels, self.cfg.hold_labels)):
                return
            # Our event horizon is cleanup metadata, not an external start gate.
            # _resume_one removes it through the existing guarded on_end path.
            if task.get("start_after") and not own_schedule(task["start_after"], a.wait):
                not_before = parse_time(task["start_after"])
                if not_before is None or not_before.timestamp() > current_time:
                    return
            pending["state"], pending["clock_watermark"] = "cancelled", current_time
            event = "The owner withdrew this queue request by removing fleet-starvation-wake; continue the task under its current instructions. Queue recovery was not asserted."
            if self.life.to_ready(a, marks={
                    queue_wait.key(req): json.dumps(pending),
                    queue_wait.consumed_key(self.agent_id, req["contract"]): "withdrawn"},
                    expect="waiting", expect_wait=a.wait,
                    wake_text=prompts.wake_prompt(task, event)):
                self.emit("wake", a, event="queue request explicitly withdrawn")
            return
        # Receipt reads are local and cheap. Source polling also detects new
        # demand without a receipt, but never retries Mesh each Runner tick.
        try:
            receipt = queue_wait.read_json(self.cfg.state_dir / "queue-wait-receipts.json")
        except (OSError, ValueError, TypeError):
            receipt = None
        checked = pending["source_checked_at"]
        if checked and current_time < checked + queue_wait.SOURCE_INTERVAL:
            return
        pending["clock_watermark"] = pending["source_checked_at"] = current_time
        # Write the attempt before I/O, including errors/429, so restart cannot
        # reset the bounded retry cadence. No mark writes on intervening ticks.
        self.store.mark(a.agent, a.task_id, queue_wait.key(req), json.dumps(pending))
        try:
            source = self._queue_source(task, current_time)
        except MeshError:
            return
        if source and req["contract"].get("mode") == "any":
            # An explicit `WAIT queue:` keeps its event meaning; a served wake leaves its residual.
            source = queue_wait.effective(self.store, a, self.agent_id, source)
        if source != req["contract"]:
            # A new machine demand supersedes this identity without waking an LLM.
            if source and source["observed_at"] > req["contract"]["observed_at"]:
                pending["state"] = "cancelled"
                replacement = queue_wait.new_request(a.task_id, source)
                wait = {k: v for k, v in a.wait.items() if k != "queue_delivery"}
                wait["queue_request"] = replacement
                mark = queue_wait.intent(a, replacement, self.agent_id, current_time)
                mark["source_checked_at"] = current_time
                self.store.update_with_marks(a, {queue_wait.key(req): json.dumps(pending),
                                               queue_wait.key(replacement): json.dumps(mark)},
                    expect="waiting", expect_wait=a.wait, wait=wait)
            return
        finished = time.time()
        if (not queue_wait.stamp(finished) or finished < current_time
                or not queue_wait.available(
                    receipt, req, finished, queue_wait.published_manifest(self.store))):
            self._first_move(a, task, req, pending, finished)
            return
        pending["state"], pending["clock_watermark"] = "complete", finished
        event = "fresh queue availability verified for the exact requested developers and projects"
        # Ready state IS the durable wake destination. Complete and effect share
        # a transaction, so restart cannot replay the effect-completion gap.
        def still_fresh():
            checked = time.time()
            return checked >= finished and queue_wait.available(
                receipt, req, checked, queue_wait.published_manifest(self.store))
        residual = queue_wait.residual_mark(self.agent_id, req, receipt)
        if self.life.to_ready(a, marks={queue_wait.key(req): json.dumps(pending), "met_wake": a.id,
                    **residual,
                    queue_wait.consumed_key(self.agent_id, req["contract"]): "fulfilled",
                queue_wait.delivered_key(self.agent_id, req["contract"]): "fulfilled",
                queue_wait.FLOOR_KEY: queue_wait.raised_floor(
                    self.store, a.agent, a.task_id, req["contract"])},
                expect="waiting", expect_wait=a.wait,
                validate=still_fresh,
                wake_text=prompts.wake_prompt(task, event)):
            self.emit("wake", a, event=event)

    def _first_move(self, a: Attempt, task: dict, req: dict, pending: dict, current_time: float) -> None:
        """A new refill request is addressed to the lead, who must create the work the queue
        waits for: availability can never arrive before the lead's first turn. Exactly one
        owner turn per source identity, committed with its delivery mark; this wake is not
        fulfilment, the request stays pending for the actual todo/start."""
        owner = self.agent_id
        if queue_wait.delivered(self.store, a, owner, req["contract"]):
            return
        start_after = task.get("start_after")
        if start_after and not own_schedule(start_after, a.wait):
            not_before = parse_time(start_after)
            if not_before is None or not_before.timestamp() > current_time:
                return
        event = ("a new queue refill request addressed to you has not been acted on yet: create or "
                 "assign the work for the requested developers and projects now, then wait for it. "
                 "This turn is not a fulfilment, the request stays open until that work is actually available.")
        # READY + wake text is the outbox; the delivered mark rides in the wait and is
        # committed by the spawn, so a refused gate/cap/crash never consumes the first move.
        wait = dict(a.wait, queue_delivery={"key": queue_wait.delivered_key(owner, req["contract"]),
                                            "value": "delivered",
                                            "floor": queue_wait.raised_floor(
                                                self.store, a.agent, a.task_id, req["contract"])})
        if self.life.to_ready(a, marks={queue_wait.key(req): json.dumps(pending)},
                expect="waiting", expect_wait=a.wait, wait=wait,
                wake_text=prompts.wake_prompt(task, event)):
            self.emit("wake", a, event="queue refill first move")

    def _reconcile_card_wait(self, a: Attempt, task: dict, comments: list[dict]) -> bool:
        """True holds this card WAIT for the tick: the formal dependency disagrees with the target the
        wait observes, or the edge set cannot be read. A newer wait replaces this one only through Mesh
        (a typed ``wait_for`` read when the turn settles); text in a comment is never owner intent."""
        return card_wait_reconcile.blocks_stale_observation(
            self.mesh.dependencies(a.task_id), a.task_id, a.wait.get("target"))

    def _wake_removed_card_edge(self, a: Attempt, task: dict) -> bool:
        """A user deleted the blocks edge this card WAIT created: wake the same attempt once.

        Same attempt/session, no new spawn. Exactly-once by the waiting->ready CAS on
        the exact wait plus a per-edge mark; an unreadable edge set or a remaining
        unsatisfied blocker leaves the WAIT untouched."""
        if a.state != "waiting" or not a.wait.get("edge"):
            return False
        try:
            rows = self.mesh.dependencies(a.task_id)
        except MeshError:
            return False
        edge_id = card_wait_reconcile.removed_wait_edge(rows, a.wait, a.task_id)
        if not edge_id:
            return False
        key = "card_edge_removed:" + a.id + ":" + edge_id
        if self.store.mark(self.agent.name, a.task_id, key):
            return False
        expected = copy.deepcopy(a.wait)
        wait = copy.deepcopy(expected)
        wait.pop("edge", None)
        event = (f"the blocking link to #{wait.get('target')} was removed by a user while that card is "
                 "still open: re-decide the next step of this work from the changed input "
                 "(the removal is neither approval nor completion of the target). First re-read the "
                 "card's current dependencies: if a blocking link to it exists again, wait on it again "
                 "instead of continuing")
        def still_removed():
            # Mesh may restore the link between the read above and this commit; the
            # read is stale then. Re-read inside the CAS transaction and fail closed
            # (WAIT, edge and dedup mark untouched) unless the edge is still provably gone.
            try:
                return card_wait_reconcile.removed_wait_edge(
                    self.mesh.dependencies(a.task_id), expected, a.task_id) == edge_id
            except MeshError:
                return False
        removed_mark = {}
        if wait.get("target"):
            removed_mark[f"{EDGE_REMOVED_MARK}:{wait['target']}"] = edge_id
        if self.life.to_ready(a, marks={key: edge_id, **removed_mark}, expect="waiting", expect_wait=expected,
                validate=still_removed,
                wait=wait, wake_text=prompts.wake_prompt(task, event)):
            self.emit("wake", a, event="card edge removed")
        return True

    def _wake_satisfied_card_edge(self, a: Attempt, task: dict) -> bool:
        """The edge this card WAIT created was narrowed by its owner to a typed condition
        (access_ready/contract_ready/artifact_published/shipped/deployed/accepted) and Mesh
        reports that exact condition satisfied: wake the same attempt once. The target's own
        state is deliberately not read: a typed condition is satisfied before the card closes, and a
        closed target is the ordinary observer's wake; both end in the one waiting->ready CAS, so
        whichever comes first is the single wake. Only Mesh's own boolean counts (never prose, an LLM or another edge);
        an unsatisfied, unknown, foreign or revoked verdict wakes nothing."""
        if a.state != "waiting" or not (a.wait.get("edge") or a.wait.get("observe_edge")):
            return False
        try:
            rows = self.mesh.dependencies(a.task_id)
        except MeshError:
            return False
        edge = card_wait_reconcile.satisfied_wait_edge(rows, a.wait, a.task_id)
        if not edge:
            return False
        key = f"card_edge_satisfied:{a.id}:{edge['id']}:{edge['condition']}"
        if self.store.mark(self.agent.name, a.task_id, key):
            return False
        expected = copy.deepcopy(a.wait)
        wait = copy.deepcopy(expected)
        event = (f"the typed condition {edge['condition']} of your WAIT on #{wait.get('target')} is satisfied "
                 "(Mesh's own verdict on the edge); the card itself may still be open: continue the work this "
                 "condition releases; final acceptance gates that the card still holds are not released")

        def still_satisfied():
            try:
                again = card_wait_reconcile.satisfied_wait_edge(
                    self.mesh.dependencies(a.task_id), expected, a.task_id)
                return bool(again) and again["id"] == edge["id"] and again["condition"] == edge["condition"]
            except MeshError:
                return False
        if self.life.to_ready(a, marks={key: edge["id"]}, expect="waiting", expect_wait=expected,
                validate=still_satisfied, wait=wait, wake_text=prompts.wake_prompt(task, event)):
            self.emit("wake", a, event="card edge condition satisfied", condition=edge["condition"])
        return True

    def _wake_prep_generation(self, a: Attempt, task: dict, comments: list[dict]) -> bool:
        """next-action v1 (opt-in), for a task whose attempt already stands in a card WAIT: a NEW
        projection content (next_action.dispatched) that still says continue_prep wakes the same
        attempt once; a new generation with the recorded content only moves the mark. The
        selector never offers such a task (candidates() skips held attempts), so without this a
        generation change after the first prep would never reach the consumer. Same clearance
        and mark as the first prep; the edges stay open, nothing is released or satisfied here.
        It runs before the stale-observation guard (which holds every open typed edge)."""
        if (not getattr(self.agent, "next_action_prep", False) or a.state != "waiting"
                or a.wait.get("kind") != "card"):
            return False
        try:
            pairs = blocking_edges(self.mesh, self.cats, a.task_id)
            if not pairs:
                return False
            projection = self.mesh.next_action(a.task_id)
            generation, _why = next_action.clearance(a.task_id, [e for _b, e in pairs], projection)
        except MeshError:
            return False
        # a generation with the recorded content is not news (this wait re-declared with a new edge
        # id, a push or verdict on the blocker that releases nothing): dispatched() moves the mark
        if not generation or next_action.dispatched(self.store, self.agent.name, a.task_id, generation, projection):
            return False
        expected = copy.deepcopy(a.wait)
        event = (f"the next-action projection of this card has changed (generation {generation}): continue the "
                 "prep stage once; the open typed edges stay open and the final acceptance gates are not released")
        mark = next_action.mark_value(generation, a.id, projection)
        if self.life.to_ready(a, marks={next_action.MARK: mark}, expect="waiting", expect_wait=expected,
                wait=copy.deepcopy(expected), wake_text=prompts.wake_prompt(task, event)):
            self.store.event(a.id, "next_action_prep", generation)
            self.emit("wake", a, event="next-action prep generation", generation=generation)
        return True

    def _maintenance_held(self, a: Attempt) -> bool:
        """An open maintenance window closes wake, suspend, resume and admission of this attempt."""
        return maintenance.held(self.store, attempt=a.id) is not None

    def _wake_budgeted(self, a: Attempt) -> None:
        """One WAIT observation under one shared deadline. A failed read leaves the wait, lease,
        checkpoint and auth hold as they were and is recorded with a safe cause; the next regular
        check runs again (no quarantine: a slow Mesh is not a fault of this attempt).

        Every way a waiting attempt leaves its wait runs through here (``_wake_one`` and the
        ``_wake_*`` observers it dispatches to), so this is where a Mesh wait it observed is resolved."""
        mesh_wait = str((a.wait or {}).get("mesh_wait_id") or "")
        met_before = self.store.mark(self.agent.name, a.task_id, "met_wake") if mesh_wait else None
        try:
            self._wake_observed(a)
        finally:
            if mesh_wait:
                try:
                    self._resolve_left_wait(a.id, mesh_wait, met_before)
                except Exception as e:               # noqa: BLE001 - bookkeeping never blocks a wake
                    log.warning("%s: #%s Mesh wait %s resolve skipped: %r", self.agent.name, a.task8, mesh_wait, e)

    # A wait whose every check fails to read is not observed at all: after this many failures in a row
    # spanning at least this long, its owner is woken with the cause instead of parking for good.
    WAKE_READ_FAILURES = 3
    WAKE_READ_FAILURE_SPAN = dt.timedelta(hours=6)
    READ_FAILURES = "wake_read_failures"

    def _wake_observed(self, a: Attempt) -> None:
        cause = ""
        with observation_budget.observe(self.cfg.wake_budget_seconds) as obs:
            try:
                self._wake_one(a)
            except Exception as e:                       # noqa: BLE001 - classified below
                if not observation_budget.classify(e):
                    raise
                cause = observation_budget.describe(e, obs)
                log.warning("%s: wake #%s: %s", self.agent.name, a.task8, cause)
                self.store.event(a.id, "wake_read_failed", cause)
        if cause:
            self._count_read_failure(a, cause)
        else:
            self._clear_read_failures(a)

    def _read_failure_state(self, a: Attempt) -> dict:
        """The consecutive read failures of the attempt's current wait: memory first, then the durable
        mark (one store read per attempt and process), so a restart does not reset the count."""
        state = self._read_failures.get(a.id)
        if state is None:
            got = self.store.mark(self.agent.name, a.task_id, self.READ_FAILURES)
            try:
                state = json.loads(got[0]) if got and got[0] else {}
            except ValueError:
                state = {}
            if not isinstance(state, dict) or state.get("attempt") != a.id:
                state = {}
            self._read_failures[a.id] = state
        return state

    def _clear_read_failures(self, a: Attempt) -> None:
        if self._read_failure_state(a):
            self._read_failures[a.id] = {}
            self.store.mark(self.agent.name, a.task_id, self.READ_FAILURES, "")

    def _count_read_failure(self, a: Attempt, cause: str) -> None:
        """One more failed check of the wait in a row. At ``WAKE_READ_FAILURES`` spanning at least
        ``WAKE_READ_FAILURE_SPAN`` the owner is woken with the cause, once per wait: the target is
        UNKNOWN, not done, so the owner checks it and declares the next step."""
        stored = self.store.get(a.id)
        if stored is None or stored.state != "waiting":
            return
        generation = wait_generation(stored.wait or {})
        state = self._read_failure_state(stored)
        if state.get("generation") != generation:
            state = {"attempt": stored.id, "generation": generation, "n": 0, "first": now().isoformat()}
        state["n"] = int(state.get("n", 0) or 0) + 1
        self._read_failures[stored.id] = state
        self.store.mark(self.agent.name, stored.task_id, self.READ_FAILURES, json.dumps(state))
        first = parse_time(state.get("first")) or now()
        span = now() - first
        if state["n"] < self.WAKE_READ_FAILURES or span < self.WAKE_READ_FAILURE_SPAN:
            return
        wait = copy.deepcopy(stored.wait or {})
        ref = f"{wait.get('kind') or ''} {wait.get('target') or wait.get('handle') or ''}".strip()
        event = (f"the check of your wait ({ref}) failed {state['n']} times in a row over "
                 f"{span.total_seconds() / 3600:.1f}h, last: {cause}. Its target is UNKNOWN (unread, not done): "
                 "check it yourself and declare the next step, or the same wait again if it still applies")
        try:
            self._end_on_wake(stored, wait, f"woken: {event[:120]}")
        except Exception as e:                   # noqa: BLE001 - the channel may be the broken part
            log.warning("%s: #%s wait cleanup after read failures skipped: %r", self.agent.name, stored.task8, e)
        stub = {"id": stored.task_id, "title": stored.title}
        if self.life.to_ready(stored, marks={}, expect="waiting", expect_wait=stored.wait, wait=wait,
                              wake_text=prompts.wake_prompt(stub, event)):
            self._read_failures[stored.id] = {}
            self.store.mark(self.agent.name, stored.task_id, self.READ_FAILURES, "")
            self.store.event(stored.id, "wake_read_failures_woke", str(state["n"]))
            self.emit("wake", stored, event=event[:200])
            log.info("%s: #%s woke: %s", self.agent.name, stored.task8, event[:200])

    # ------------------------------------------------------------ Mesh wait resolution
    # The pending resolve of a Mesh wait (JSON: attempt, wait, resolution, cause, tries), per task; and the
    # id of the last wait resolved (or given up on), so the same wait is never sent twice.
    WAIT_RESOLVE = "mesh_wait_resolve"
    WAIT_RESOLVED = "mesh_wait_resolved"
    WAIT_RESOLVE_TRIES = 3

    def _resolve_left_wait(self, attempt_id: str, wait_id: str, met_before: tuple[str, str] | None) -> None:
        """The attempt observed Mesh wait ``wait_id``; if it no longer does (woken, superseded, ended because
        the card left the lane), tell Mesh: ``met`` when the awaited event arrived, ``cancelled`` otherwise.
        The event arrived when this very observation marked the wake met (``met_wake``) and the wait was not
        superseded by the agent's own NEXT. Mesh would end the wait anyway when the next outcome replaces it
        or the card closes; resolving it now keeps the card's runtime state honest in between."""
        current = self.store.get(attempt_id)
        if current is None or (current.state == "waiting"
                               and str((current.wait or {}).get("mesh_wait_id") or "") == wait_id):
            return                                # still observed (or a read failed): nothing ended
        met_after = self.store.mark(self.agent.name, current.task_id, "met_wake")
        met = (current.state == "ready" and met_after is not None and met_after[0] == attempt_id
               and met_after != met_before and not (current.wait or {}).get("superseded"))
        cause = (prompts.wake_event(current.wake_text) if current.state == "ready" else current.note) or (
            f"the attempt is {current.state}")
        self._queue_wait_resolve(current, wait_id, "met" if met else "cancelled", cause)

    def _queue_wait_resolve(self, a: Attempt, wait_id: str, resolution: str, cause: str) -> None:
        """Record the resolve durably, then send it. Best effort: it never blocks the wake it follows."""
        done = self.store.mark(self.agent.name, a.task_id, self.WAIT_RESOLVED)
        if done and done[0] == wait_id:
            return
        pending = {"attempt": a.id, "wait": wait_id, "resolution": resolution,
                   "cause": " ".join(cause.split())[:200], "tries": 0}
        self.store.mark(self.agent.name, a.task_id, self.WAIT_RESOLVE, json.dumps(pending))
        self._send_wait_resolve(a.task_id, pending)

    @staticmethod
    def _wait_resolve_record(raw: str | None) -> dict | None:
        """The pending resolve stored under ``WAIT_RESOLVE``, or None when it is missing or malformed.
        ``_queue_wait_resolve`` writes every field, so each is required: a non-empty text ``wait``, a
        ``met``/``cancelled`` ``resolution``, a text ``attempt`` and ``cause``, and non-negative integer
        ``tries``. A field absent, null or of another type makes the whole record malformed; a
        malformed record is never sent as it is."""
        try:
            pending = json.loads(raw) if raw else None
        except (TypeError, ValueError):
            return None
        if not isinstance(pending, dict):
            return None
        tries = pending.get("tries")
        if (not isinstance(pending.get("wait"), str) or not pending["wait"]
                or pending.get("resolution") not in ("met", "cancelled")
                or not all(isinstance(pending.get(k), str) for k in ("attempt", "cause"))
                or isinstance(tries, bool) or not isinstance(tries, int) or tries < 0):
            return None
        return pending

    def _retry_wait_resolves(self) -> None:
        """Resend resolves a transient failure left pending (``WAIT_RESOLVE_TRIES`` sends in all). A
        malformed record is dropped; a server-observed wait's resume rebuilds its own."""
        for task_id, raw in self.store.marked(self.agent.name, self.WAIT_RESOLVE).items():
            pending = self._wait_resolve_record(raw)
            if pending is None:
                self.store.mark(self.agent.name, task_id, self.WAIT_RESOLVE, "")
                continue
            self._send_wait_resolve(task_id, pending)

    def _settle_wait_resolve(self, a: Attempt, wait_id: str) -> bool:
        """True once Mesh wait ``wait_id`` has a final resolve (``WAIT_RESOLVED``: sent, already ended
        by Mesh, met on its receipt, or given up after ``WAIT_RESOLVE_TRIES``). Until then the resume
        of a server-observed wait keeps its edge (``_end_on_wake``): its removal would end the wait as
        ``invalid`` first. One more try is sent here; a record that is missing, malformed in any field
        (``_wait_resolve_record``) or another wait's is rebuilt for this wait as ``cancelled`` (a held
        server-observed wake is never met), so the budget always runs out and the edge is never held
        for good."""
        if not wait_id:
            return True
        done = self.store.mark(self.agent.name, a.task_id, self.WAIT_RESOLVED)
        if done and done[0] == wait_id:
            return True
        raw = self.store.mark(self.agent.name, a.task_id, self.WAIT_RESOLVE)
        pending = self._wait_resolve_record(raw[0] if raw else None)
        if pending is None or pending["wait"] != wait_id:
            cause = prompts.wake_event(a.wake_text) or "the runner stopped observing it"
            pending = {"attempt": a.id, "wait": wait_id, "resolution": "cancelled",
                       "cause": " ".join(cause.split())[:200], "tries": 0}
            self.store.mark(self.agent.name, a.task_id, self.WAIT_RESOLVE, json.dumps(pending))
        self._send_wait_resolve(a.task_id, pending)
        done = self.store.mark(self.agent.name, a.task_id, self.WAIT_RESOLVED)
        return bool(done and done[0] == wait_id)

    def _send_wait_resolve(self, task_id: str, pending: dict) -> None:
        """One ``POST /tasks/:id/waits/:wait_id/resolve``. Success, 404 (no such wait) and 409 (the wait
        already ended otherwise) are final; anything else, an unexpected exception included, counts as
        one try and stays pending until the tries are spent, so a pending resolve always ends. A
        failure is logged and recorded as an ``mesh_wait_resolve_failed`` event once per wait."""
        wait_id, attempt_id = str(pending["wait"]), str(pending.get("attempt") or "")
        sent = pending.get("tries")
        tries = (sent if isinstance(sent, int) and not isinstance(sent, bool) and sent > 0 else 0) + 1
        try:
            self.mesh.resolve_wait(task_id, wait_id, str(pending.get("resolution") or "cancelled"),
                                   str(pending.get("cause") or "") or "the runner stopped observing it")
            error = None
        except MeshError as e:
            error = e
        except Exception as e:                   # noqa: BLE001 - transport outside MeshClient, or a bug: one try
            error = MeshError(0, f"{type(e).__name__}: {str(e)[:200]}")
        final = error is None or error.status in (404, 409) or tries >= self.WAIT_RESOLVE_TRIES
        if error is not None and tries == 1:
            detail = {"wait": wait_id, "resolution": pending.get("resolution"), "status": error.status,
                      "final": final}
            if attempt_id:
                self.store.event(attempt_id, "mesh_wait_resolve_failed", json.dumps(detail))
            log.warning("%s: #%s resolving Mesh wait %s failed: %s%s", self.agent.name, task_id[:8], wait_id,
                        error, "" if final else "; retried on the next ticks")
        if not final:
            self.store.mark(self.agent.name, task_id, self.WAIT_RESOLVE, json.dumps({**pending, "tries": tries}))
            return
        self.store.mark(self.agent.name, task_id, self.WAIT_RESOLVE, "")
        self.store.mark(self.agent.name, task_id, self.WAIT_RESOLVED, wait_id)
        if error is None:
            if attempt_id:
                self.store.event(attempt_id, "mesh_wait_resolved", f"{wait_id}:{pending.get('resolution')}")
            self.emit("mesh_wait_resolved", None, task=task_id, wait=wait_id, resolution=pending.get("resolution"))
        elif tries > 1:
            log.warning("%s: #%s resolving Mesh wait %s: given up after %d tries (%s)", self.agent.name,
                        task_id[:8], wait_id, tries, error)

    def _wake_native(self, a: Attempt, task: dict) -> None:
        with native_result_config.paths(self.cfg) as native:
            # No generic comment, own NEXT, cycle or age observer on this predicate.
            if a.wait.get("native_delivery_failed"):
                return  # explicit integration repair, never an automatic agent-turn retry
            expected = copy.deepcopy(a.wait)
            wait = copy.deepcopy(expected)
            try:
                if native.journal is None:
                    raise native_result_wait.Refused("native_result_dir is not configured")
                ledger = native_result_wait.Ledger(native.journal)
                packet = native_result_wait.observe(ledger, wait.get("target"),
                    dataclasses.asdict(a), task, self.agent_id,
                    channels=native.channels)
            except (native_result_wait.Refused, OSError) as exc:
                blocked = {"owner": self.agent_id, "reason": str(exc)[:512]}
                if wait.get("native_integration_blocked") != blocked:
                    wait["native_integration_blocked"] = blocked
                    if self.store.update_with_marks(a, {}, expect="waiting", expect_wait=expected, wait=wait):
                        self.emit("native_integration_blocked", a, **blocked)
                return
            wait.pop("native_integration_blocked", None)
            if packet is not None:
                key = "native_delivery:" + packet["registration"]
                prior = self.store.mark(self.agent.name, a.task_id, key)
                if not prior or prior[0] != packet["event"]:
                    wait["native_packet"] = packet
                    # READY, pending prompt and duplicate-suppression mark are one
                    # normal Store CAS. Source/outbox cursor remains UNACKNOWLEDGED.
                    if self.life.to_ready(a, marks={key: packet["event"]},
                            expect="waiting", expect_wait=expected, wait=wait,
                            wake_text=prompts.wake_prompt(task, native_result_wait.wake_text(packet))):
                        self.emit("wake", a, event="native:" + packet["event"])
                    return
            if wait != expected:
                self.store.update_with_marks(a, {}, expect="waiting", expect_wait=expected, wait=wait)

    def _hold_native(self, a: Attempt, reason: str) -> None:
        wait = copy.deepcopy(a.wait)
        packet = wait.get("native_packet") or (wait.get("native_grant") or {}).get("packet")
        if not packet:
            raise RuntimeError("native delivery hold has no durable packet")
        blocked = {"owner": self.agent_id, "reason": reason[:512]}
        wait.update(kind="native", target=packet["registration"], until="",
                    native_delivery_failed=blocked)
        # Persist failure grounds before the normal controller release path.
        if not self.store.update_with_marks(a, {}, expect=a.state, expect_wait=a.wait,
                wait=wait, note="native transport integration blocked"):
            return
        self.emit("native_delivery_failed", a, **blocked)
        self._comment(a.task_id, "[runner] Native transport integration blocked; "
            + "owner=" + self.agent_id + " registration=" + packet["registration"]
            + " event=" + packet["event"] + ". Reason: " + blocked["reason"]
            + ". Pending transport cursor retained; no timer or automatic agent-turn retry. "
            + "Repair/rebind the native delivery before rearming its wait.", key=f"native-held|{a.id}|{a.turns}")
        self._release_gate(a, "native-integration-held")
        self._release_checkout(a)
        self.life.to_waiting(a, pid=0, stamp="", wake_text="")

    def _settle_native(self, a: Attempt, task: dict) -> bool:
        with native_result_config.paths(self.cfg) as native:
            grant = (a.wait or {}).get("native_grant")
            if not grant:
                return True
            try:
                if native.journal is None:
                    raise native_result_wait.Refused("native_result_dir is not configured")
                ledger = native_result_wait.Ledger(native.journal)
                result = native_result_resume.consume(ledger, grant,
                    dataclasses.asdict(a), task, self.agent_id)
            except (native_result_wait.Refused, OSError) as exc:
                self._hold_native(a, str(exc))
                return False
            if result["ack"] is None:
                if result["grant"]["source"]["cursor"] != grant["source"]["cursor"]:
                    # Bounded file scan continuation at settle; no new child turn.
                    wait = copy.deepcopy(a.wait)
                    wait["native_grant"] = result["grant"]
                    self.store.update_with_marks(a, {}, expect="running", expect_wait=a.wait, wait=wait)
                else:
                    self._hold_native(a, "receiver turn ended without source-proven consumption ACK")
                return False
            packet = grant["packet"]
            receipt = {"registration": packet["registration"], "event": packet["event"],
                       "registered_receiver": packet["receiver"], "resumed_receiver": grant["receiver"],
                       "source": result["grant"]["source"], "ack": result["ack"]}
            wait = copy.deepcopy(a.wait)
            wait.pop("native_grant", None)
            wait.pop("native_packet", None)
            # Ledger ACK precedes Store receipt. A crash between them repeats the
            # source-proven ACK idempotently, without another receiver launch.
            if not self.store.update_with_marks(a,
                    {"native_ack:" + packet["registration"]: json.dumps(receipt, sort_keys=True)},
                    expect="running", expect_wait=a.wait, wait=wait):
                return False
            self.emit("native_ack", a, registration=packet["registration"],
                      event=packet["event"], duplicate=result["ack"]["duplicate"])
            return True

    def _native_rebind_request(self, request: dict) -> str:
        with native_result_config.paths(self.cfg) as native:
            native_result_rebind.validate(request, self.agent.name)
            a = self.store.get(request["attempt"])
            if a is None or a.agent != self.agent.name or a.task_id != request["task"]:
                return "rejected_identity"
            key = "native_rebind:" + request["request_id"]
            prior = self.store.mark(a.agent, a.task_id, key)
            if prior:
                return "applied" if json.loads(prior[0])["request"] == request else "rejected_request_reuse"
            if request["expires"] <= int(time.time()):
                return "expired"
            if self._maintenance_held(a):
                return "rejected_maintenance_hold"
            task = self._task(a.task_id)  # fresh Mesh read; never comment/age-derived authority
            if not self._still_ours(task, a.mode):
                return "rejected_ownership"
            try:
                if native.journal is None:
                    raise native_result_wait.Refused("native_result_dir is not configured")
                wait, audit = native_result_rebind.plan(
                    native_result_wait.Ledger(native.journal), request,
                    dataclasses.asdict(a), task, self.agent_id,
                    channels=native.channels)
            except (ValueError, OSError, TypeError, KeyError):
                return "rejected_native_rebind_fence"
            expected = copy.deepcopy(a.wait)
            def same_receiver():
                current = self.store.get(a.id)
                return bool(current and current.agent == self.agent.name
                            and current.task_id == request["task"]
                            and current.session_id == request["session"]
                            and not current.checkout and not current.pid)
            if not self.life.to_waiting(a, marks={key: json.dumps(audit, sort_keys=True)},
                    expect=a.state, expect_wait=expected, validate=same_receiver,
                    wait=wait, wake_text="", note="explicit native rebind"):
                return "rejected_cas"
            self.emit("native_rebind", a, request_id=request["request_id"],
                      registration=request["registration"], old_registration=request["old_registration"])
            return "applied"

    def _reject_quota_time_wait(self, a: Attempt, task: dict) -> None:
        """Remove only this attempt's obsolete quota schedule; ordinary admission still applies."""
        self._end_time_wait(a, task, QUOTA_TIME_WAIT_GUIDANCE, why="quota time WAIT rejected",
                            flag="quota_wait_rejected", event="quota_time_wait_rejected")

    def _end_time_wait(self, a: Attempt, task: dict, guidance: str, *, why: str, flag: str, event: str) -> None:
        """End this attempt's time wait and resume the same session with ``guidance``: only the
        runner's own schedule of that wait goes (another author's start_after and the gates stay), and
        nothing is counted against the card."""
        expected = copy.deepcopy(a.wait)
        current = self.store.get(a.id)
        if (not current or current.agent != self.agent.name or current.task_id != a.task_id
                or current.state != a.state or current.wait != expected):
            return
        wait = copy.deepcopy(expected)
        self.effects.on_end(a, wait, why, close_request=False)
        for key in ("kind", "until", "external_time", "line", "note"):
            wait.pop(key, None)
        wait[flag] = True
        if self.life.to_ready(a, marks={}, expect=a.state, expect_wait=expected,
                wait=wait,
                wake_text=prompts.wake_prompt(task, guidance)):
            self.store.event(a.id, event)
            self._open_mr_checked.pop(a.id, None)

    def _open_mr_time_wait(self, task: dict, link_count_fresh: bool = False) -> str:
        """The refusal of a time WAIT on ``task`` while one of its merge requests is open
        (``open_mr_time_wait_guidance``); '' accepts the wait.

        Mesh's links name the candidates: every merge request link Mesh does not hold as merged or
        closed (its sync can be hours old either way). The forge decides: only a merge request it reads
        as opened refuses. What cannot be read (the links, the forge, a link on another host, no forge
        observer at all) accepts the timer and is logged: an outage must not turn a valid external
        schedule into a correction. ``link_count_fresh``: ``task`` was just read, so its
        ``vcs_link_count`` of 0 means no links and nothing is read; a task read when the turn started
        may predate the merge request the turn opened."""
        tid = str(task.get("id") or "")
        if link_count_fresh and task.get("vcs_link_count") == 0:
            return ""
        try:
            links = self.mesh.vcs_links(tid)
        except Exception as e:  # noqa: BLE001 - fail-open: the timer is accepted, the reason logged
            log.info("%s: #%s time WAIT accepted: merge request links unreadable (%s)", self.agent.name, tid[:8], e)
            return ""
        candidates = [link for link in links if isinstance(link, dict)
                      and str(link.get("link_type") or "pr") not in ("commit", "branch", "reference")
                      and str(link.get("status") or "").lower() not in ("merged", "closed")]
        targets = []
        for link in candidates:
            url = str(link.get("url") or "")
            ref = gitlab_mr_targets([link], self.gitlab.base_url) if self.gitlab else []
            github = GITHUB_PR_URL.match(url)
            if ref:
                targets.append(ref[0])
            elif github and self.gitlab:
                targets.append(f"github:{github[1]}!{github[2]}")
            elif GITLAB_MR_URL.match(url) or github:
                log.info("%s: #%s time WAIT accepted for %s: no forge observer reads it", self.agent.name,
                         tid[:8], url[:200])
        reads = _GitLabReads(self) if targets else None
        open_mrs = []
        for target in targets:
            try:
                mr = reads.get_mr(target)
                if not isinstance(mr, dict):
                    raise ValueError("merge request unreadable")
            except Exception as e:  # noqa: BLE001 - fail-open, as above (_GitLabDown, _TargetUnreadable, ...)
                log.info("%s: #%s time WAIT accepted for %s: the forge cannot be read now (%s)", self.agent.name,
                         tid[:8], target, type(e).__name__)
                continue
            if str(mr.get("state") or "") != "opened":
                continue
            head = mr.get("head_pipeline") if isinstance(mr.get("head_pipeline"), dict) else {}
            open_mrs.append({"target": target, "sha": str(mr.get("sha") or head.get("sha") or ""),
                             "pipeline_id": head.get("id"), "pipeline_status": str(head.get("status") or "")})
        return open_mr_time_wait_guidance(open_mrs) if open_mrs else ""

    def _persisted_open_mr_refusal(self, a: Attempt, task: dict) -> str:
        """``_open_mr_time_wait`` for a time wait already sleeping (declared before this rule, or before
        its card's merge request was opened), at most once per ``OPEN_MR_RECHECK_SECONDS``."""
        mono = time.monotonic()
        if mono < self._open_mr_checked.get(a.id, 0.0):
            return ""
        if len(self._open_mr_checked) > 512:
            self._open_mr_checked = {k: v for k, v in self._open_mr_checked.items() if v > mono}
        self._open_mr_checked[a.id] = mono + OPEN_MR_RECHECK_SECONDS
        return self._open_mr_time_wait(task, link_count_fresh=True)

    def _wake_server_card(self, a: Attempt, task: dict) -> None:
        # The source receipt is authoritative for the TARGET's event. Never fall through to legacy
        # edge/target readers (the target may sit in a workspace this lane's key cannot read),
        # including when this read fails.
        expected = copy.deepcopy(a.wait)
        receipt = self.mesh.wait_receipt(a.task_id, expected["mesh_wait_id"])
        try:
            met, event = card_wait.receipt_event(expected, receipt, a.task_id, self.agent_id)
        except ValueError as exc:
            self.store.event(a.id, "wake_receipt_invalid", str(exc))
            return
        if not event:
            # Pending receipt: the target event stays held, exactly as an open typed edge holds it on a
            # runner-observed wait. What happens on this card itself (an @-mention, a question
            # delivered here by ask_agent, a person) and a wait cycle read from the runner's own store
            # are news for this agent; Mesh never resolves the receipt on them (seen: a server-observed
            # wait slept through a person's question on its own card while the target stayed open).
            wait = copy.deepcopy(expected)
            wait.pop("card_comment_observation", None)
            cycle = self._wait_cycle(a, wait)
            self._wake_held_card(a, task, expected, wait, cycle or own_card_comment_event(
                self.mesh.comments(a.task_id), wait, self.agent_id, now(), comment_wake=self.cfg.comment_wake,
                agent_name=self.own_handles, always_from=self.cfg.comment_wake_always_from),
                wait.get("cycle_told") if cycle else None)
            return
        marks = {"met_wake": a.id} if met else {}
        if self.life.to_ready(a, marks=marks, expect="waiting", expect_wait=expected,
                wait=copy.deepcopy(expected), wake_text=prompts.wake_prompt(task, event)):
            self.store.mark(self.agent.name, a.task_id, self.WAIT_RESOLVED, expected["mesh_wait_id"])
            self.emit("wake", a, event=event)

    def _wake_one(self, a: Attempt) -> None:
        if self._maintenance_held(a):
            return                           # WAIT stays exactly as declared until the owner finishes
        task = self._task(a.task_id)
        if not self._still_ours(task, a.mode):
            queue_wait.cancel(self.store, a)
            self._note_ownership_loss(a, task)
            self._finish(a, "completed", "task left the agent while waiting")
            return
        if quota_time_wait(a.wait):
            self._reject_quota_time_wait(a, task)
            return
        if a.mode == "work" and a.wait.get("kind") == "time" and (refusal := self._persisted_open_mr_refusal(a, task)):
            self._end_time_wait(a, task, refusal, why="time WAIT on an open merge request ended",
                                flag="open_mr_time_wait_rejected", event="open_mr_time_wait_rejected")
            return
        if a.wait.get("kind") == "card" and a.wait.get("server_observed") is True:
            self._wake_server_card(a, task)
            return
        if a.wait.get("kind") == "ops-review":
            # Retired observer: preserve any legacy wait without a generic comment/time wake.
            return
        if a.wait.get("kind") == "native":
            self._wake_native(a, task)
            return
        comments = None
        # An open typed edge (or an edge set that cannot be read) holds the TARGET's event only: no
        # "target closed/shipped" and no edge wake while it stands. A comment on this card that may
        # wake it (an @-mention, a question delivered here, a person) and a wait cycle are news for
        # this agent and are still checked below (seen: a typed card wait slept through the question
        # its target's owner asked on it, and both sides waited on each other).
        target_held = False
        if a.mode == "work" and a.wait.get("kind") == "card":
            comments = self.mesh.comments(a.task_id)
            if self._wake_prep_generation(a, task, comments):
                return
            target_held = self._reconcile_card_wait(a, task, comments)
            if not target_held:
                if self._wake_removed_card_edge(a, task):
                    return
                if self._wake_satisfied_card_edge(a, task):
                    return
        if a.mode == "work" and a.wait.get("kind") == "time":
            try:
                source = self._queue_source(task, time.time())
            except MeshError:
                return
            if source and not queue_wait.consumed(self.store, a, self.agent_id, source):
                # The source changes the predicate, not the owner's existing
                # not-before time. Do not unschedule it via on_end or fall into
                # a legacy timer/comment wake while that gate is still future.
                checked = time.time()
                for value in (a.wait.get("until"), task.get("start_after")):
                    if value:
                        until = parse_time(value)
                        if until is None or until.timestamp() > checked:
                            return
                req = queue_wait.new_request(a.task_id, source)
                wait = dict(a.wait, kind="queue", until="", queue_request=req)
                mark = queue_wait.intent(a, req, self.agent_id, time.time())
                # Adopt an already parked typed refill without spending a turn.
                self.effects.on_end(a, wait, "queue WAIT adopted", close_request=False)
                self.store.update_with_marks(a, {queue_wait.key(req): json.dumps(mark)},
                    expect="waiting", expect_wait=a.wait, wait=wait)
                return
        if a.wait.get("kind") == "queue":
            self._wake_queue(a, task)
            return
        registered = {"receipt": self._wake_receipt, "gmail": self._wake_gmail,
                      "lifecycle": self._wake_lifecycle, "recovery": self._wake_recovery}.get(a.wait.get("kind"))
        if registered is not None:
            registered(a, task)                # the registration's own event first: it carries the ack
            if a.state == "waiting":
                self._wake_registered_on_address(a, task)
            return
        if a.wait.get("kind") == "stall":
            self._wake_stall(a, task)      # its own predicate only: never the generic NEXT/comment path
            return
        # Observers mutate nested seen state. Keep both the live attempt and
        # its CAS baseline isolated from the working observation/effects copy.
        expected_wait = copy.deepcopy(a.wait)
        wait = copy.deepcopy(expected_wait)
        wait.pop("ci_observation", None)
        wait.pop("ci_action_observation", None)
        wait.pop("card_comment_observation", None)
        self._classify_person_ask(wait)
        cycle = self._wait_cycle(a, wait)
        cycle_sig = wait.get("cycle_told") if cycle else None
        if target_held:
            self._wake_held_card(a, task, expected_wait, wait, cycle or own_card_comment_event(
                comments, wait, self.agent_id, now(), comment_wake=self.cfg.comment_wake,
                agent_name=self.own_handles, always_from=self.cfg.comment_wake_always_from), cycle_sig)
            return
        event = cycle or (self._merge_event(a, wait) if wait.get("kind") == "merge" else wake_check(
            self.mesh, self.cats, self.gitlab, task, wait, self.agent_id,
            comments if comments is not None else self.mesh.comments(a.task_id), now(),
            max_wait=dt.timedelta(hours=self.cfg.max_wait_hours),
            first_recheck=dt.timedelta(hours=self.cfg.wait_first_recheck_hours),
            delivery_reader=lambda key: self._ci_delivered(a.task_id, key),
            allow_action_required=True, comment_wake=self.cfg.comment_wake, agent_name=self.own_handles,
            comment_wake_always_from=self.cfg.comment_wake_always_from,
            decision_wake=self.agent.decision_wake or self.cfg.decision_wake, merge_gate=self.merge_enabled,
            foreign_mr=lambda target, row: self._foreign_mr_card(a, row, target)))
        negative = wait.pop("negative_observation", None)   # telemetry only, never persisted
        if wait.get("integration_blocked") and not expected_wait.get("integration_blocked"):
            self._comment(a.task_id, "⚠️ Integration blocked: GitLab observer unavailable. "
                          f"The `{wait.get('kind')}:{wait.get('target')}` event wait and baseline "
                          "are retained without a timer/start_after. Restore the observer or "
                          "route the integration repair to its owner.", key=f"gitlab-observer-blocked|{a.id}|{a.turns}")
        met = wait.pop("met", False)
        card_delivery = wait.pop("card_comment_observation", {})
        if met and not card_delivery:
            # the awaited thing happened: whatever the agent declares next is the next step of
            # the work, not churn (counted by daily_step_budget, not daily_wait_budget)
            self.store.mark(self.agent.name, a.task_id, "met_wake", a.id)   # bound to this attempt
        if wait.pop("recheck_due", False):
            # the agent re-declares the same wait after a re-check: that is not churn, it does
            # not count against the daily wait budget, and later re-checks come less often
            self.store.mark(self.agent.name, a.task_id, "recheck_wake",
                            f"{a.id}:{int(wait.get('rechecks', 0) or 0) + 1}")   # bound to this attempt
        if event:
            if not card_delivery:
                self.effects.on_end(a, wait, f"woken: {event[:120]}", close_request=met)
            # A watched-comment claim can still lose its CAS. Retain the edge
            # until READY's existing pending_cleanup path runs on resume; an
            # early delete would itself become a false removed-edge wake.
            delivery = wait.pop("ci_observation", {})
            marks = {delivery["key"]: delivery["value"]} if met and delivery else {}
            if met and delivery:
                marks.update(delivery.get("terminal_marks", {}))
            if met and card_delivery:
                marks["met_wake"] = a.id
            action = wait.pop("ci_action_observation", {})
            if action:
                # READY + wake text is the pending outbox. A gate/cap refusal
                # must not consume it: acknowledge only with a real spawn.
                wait["ci_action_delivery"] = action
            # a cycle notice is recorded as told in the same transaction as its wake: a lost wait
            # CAS records nothing, and a signature told meanwhile by another writer does not wake
            def claim():
                if cycle_sig and self._claim_cycle(a, cycle_sig) is not True:
                    return False
                if card_delivery:
                    # Target comment cursor and READY outbox commit together. A lost
                    # wait CAS or another writer's newer delivery acknowledges nothing.
                    key = card_delivery["key"]
                    if str(self._ci_delivered(a.task_id, key)) != card_delivery["previous"]:
                        return False
                    self.store.mark(self.agent.name, a.task_id, key, card_delivery["value"])
                return True
            # Ф1: a settled pipeline, merge request or merge comes with its result already read
            detail = (ci_result_detail(self.gitlab, str(wait.get("kind") or ""), str(wait.get("target") or ""),
                                       (delivery or action).get('result'))
                      if (met or action) and not card_delivery and not cycle else "")
            if self.life.to_ready(a, marks=marks, expect="waiting", expect_wait=expected_wait,
                                  validate=claim if cycle_sig or card_delivery else None,
                                  wait=wait,
                                  wake_text=prompts.wake_prompt(task, event, detail)):
                self.emit("wake", a, event=event[:200])
                log.info("%s: #%s woke: %s", self.agent.name, a.task8, event[:120])
        else:
            dead = self._parked_dead_wait(a, wait)
            if dead:
                self.effects.on_end(a, wait, f"sent back: {dead[:120]}")
                if self.life.to_ready(a, marks={}, expect="waiting", expect_wait=expected_wait, wait=wait,
                                      wake_text=prompts.wake_prompt(task, dead)):
                    self.emit("wake", a, event=dead[:200])
                    log.info("%s: #%s woke: %s", self.agent.name, a.task8, dead[:160])
                return
            if not self.effects.adopt(a, task, wait, self.me):
                self.effects.renew(a, wait)
            self.effects.watch_delivered(a, wait)
            if wait != a.wait and not self.store.update_with_marks(
                    a, {}, expect="waiting", expect_wait=expected_wait, wait=wait):
                return                           # state or wait moved under us: the observation is stale
            if negative:
                self._record_suppressed_wake(a, negative)

    def _wake_held_card(self, a: Attempt, task: dict, expected_wait: dict, wait: dict, event: str,
                        cycle_sig: str | None) -> None:
        """A card WAIT whose target observation is held (``_reconcile_card_wait``): only a comment on
        this card or a wait cycle may end it. Same READY CAS, cycle claim and edge cleanup as any card
        wake, never ``met`` (the awaited card did not deliver). Without an event nothing is renewed or
        adopted, as before; only a cycle signature told before is kept, so it is not re-read every tick."""
        if not event:
            if wait != a.wait:
                self.store.update_with_marks(a, {}, expect="waiting", expect_wait=expected_wait, wait=wait)
            return
        self._end_on_wake(a, wait, f"woken: {event[:120]}")

        def claim():
            return not cycle_sig or self._claim_cycle(a, cycle_sig) is True
        if self.life.to_ready(a, marks={}, expect="waiting", expect_wait=expected_wait,
                              validate=claim if cycle_sig else None, wait=wait,
                              wake_text=prompts.wake_prompt(task, event)):
            self.emit("wake", a, event=event[:200], target_held=True)
            log.info("%s: #%s woke (target held by its edge): %s", self.agent.name, a.task8, event[:120])

    def _end_on_wake(self, a: Attempt, wait: dict, why: str) -> None:
        """Undo the wait's side effects as it is woken, except the edge of a server-observed card wait.
        For Mesh that edge's removal is an event of the TARGET: ``server_card_wait_dependency_event``
        ends the open wait as ``invalid``/``dependency_removed``, and the ``cancelled`` this wake owes
        (``_resolve_left_wait``) then gets 409. That edge stays on the READY wait instead: the resolve
        runs right after the wake, and ``_resume_one`` removes the edge (``pending_cleanup``) once that
        resolve is final. A lost READY CAS thereby leaves Mesh untouched as well."""
        if wait.get("kind") == "card" and wait.get("server_observed") is True:
            return
        self.effects.on_end(a, wait, why)

    PARKED_CHECK_TRIES = 3

    def _parked_dead_wait(self, a: Attempt, wait: dict) -> str:
        """The declaration rules of ``_dead_wait_text`` applied once to a typed MR wait that already
        stands, after its evaluator read the target and found nothing new (``observation_state``
        ``unchanged``). A wait declared before a rule existed (a red head re-armed after its one owner
        notice, say) would otherwise park for good: the evaluator gives that notice once per head.
        Once per wait and runner process, so an upgrade re-checks every standing wait; a read failure
        is retried on the next ticks, ``PARKED_CHECK_TRIES`` checks in all. '' = the wait stands."""
        if (a.mode != "work" or not typed_wait(wait) or wait.get("kind") != "mr"
                or wait.get("observation_state") != "unchanged" or self.gitlab is None):
            return ""
        key = f"{a.id}:{wait_generation(wait)}"
        tries = self._parked_checked.get(key)
        if tries == 0 or (tries or 0) >= self.PARKED_CHECK_TRIES:
            return ""
        try:
            text = self._dead_wait_text(a, wait["kind"], str(wait.get("target") or ""), wait.get("ci_change"),
                                        wait.get("mr_state"), parked=True)
        except Exception as exc:                # noqa: BLE001 - unreadable: the wait stands, checked again
            self._parked_checked[key] = (tries or 0) + 1
            log.info("%s: #%s standing %s wait re-check failed, wait kept: %r", self.agent.name, a.task8,
                     wait.get("kind"), exc)
            return ""
        self._parked_checked[key] = 0
        if text:
            self.store.event(a.id, "parked_wait_sent_back", text[:300])
        return text

    def _classify_person_ask(self, wait: dict) -> None:
        """Mark a decision wait whose handle is no workspace agent (a person). Waits parked before
        the marker existed carry none. A roster failure leaves the wait unmarked: unknown is
        never taken for a person."""
        if wait.get("kind") != "decision" or wait.get("recipient_id") or "person_ask" in wait:
            return
        try:
            if not self.effects._resolve_agent(str(wait.get("handle") or ""), self.me):
                wait["person_ask"] = True
        except MeshError:
            pass

    def _record_suppressed_wake(self, a: Attempt, negative: dict) -> None:
        """One ``wake_suppressed`` event per (attempt, wait generation, legacy re-check due
        moment): the age re-check was due, the observer read its target to the end and found
        nothing, so no turn was spent. Reuses the observation already made: no provider call.
        Ids, enums, hashes and times only. A failure here costs the measurement, never the wake."""
        try:
            # The observation was made on a copy: only the stored, still-waiting attempt of
            # the SAME wait generation may carry its receipt (a stale read must not).
            stored = self.store.get(a.id)
            if (not stored or stored.state != "waiting"
                    or wait_generation(stored.wait or {}) != negative["generation"]):
                return
            key = "wake_suppressed:" + hashlib.sha256(
                f"{a.id}:{negative['generation']}:{negative['legacy_due_at']}".encode()).hexdigest()[:32]
            if self.store.claim(self.agent.name, a.task_id, key, negative["legacy_due_at"]):
                self.emit("wake_suppressed", a, observer=negative["observer"],
                          wait_kind=negative["wait_kind"], generation=negative["generation"],
                          contract=negative["contract"], legacy_due_at=negative["legacy_due_at"],
                          interval_s=negative["interval_s"])
        except Exception as e:                   # noqa: BLE001 - telemetry must not block waking
            log.debug("wake_suppressed receipt: %s", e)

    # ------------------------------------------------------------ merge waits
    def _merge_event(self, a: Attempt, wait: dict) -> str:
        """Wake text for a ``merge`` wait, '' while it holds. Mutates ``wait["merge"]``.

        The runner runs the configured merge gate on the agent's behalf and judges the outcome by
        a fresh read of the merge request, never by the command's text: merged (wake with the
        merge commit), closed, a head that is not the reviewed one, a gate that refuses or fails
        (wake with its tail) wake the agent; a gate that says it is queued behind a pipeline
        (``⏳ WAIT pipeline:<project>#<id>`` as its last line) keeps the agent asleep until that
        pipeline or the merge request's head pipeline settles, or ``merge_rerun_minutes`` pass."""
        m = wait.setdefault("merge", {})
        target = str(wait.get("target") or "")
        since = parse_time(wait.get("since")) or now()
        comments = self.mesh.comments(a.task_id)
        foreign = foreign_comments(comments, self.agent_id, since)
        if foreign and self.cfg.comment_wake == "addressed":
            foreign = [x for x in foreign
                       if wakes_on_comment(x, wait, self.own_handles, self.cfg.comment_wake_always_from)]
        c = foreign[-1] if foreign else None
        if c:
            who = c.get("author_name") or (c.get("author") or {}).get("name") or "someone"
            return f"{who} commented: {(c.get('body') or '')[:300]}"
        if self.gitlab is None or not m.get("sha") or "!" not in target:
            return ""                          # no observer here: the wait stands, nothing is guessed
        job = self._merge_jobs.get(a.id)
        if job and job["result"] is None:
            return ""                          # the gate is running
        try:
            mr = self.gitlab.get_mr(target)
            state = mr.get("state") if isinstance(mr, dict) else None
            if state not in ("opened", "locked", "merged", "closed"):
                raise ValueError("MR state unavailable")
        except Exception as e:                 # noqa: BLE001 - transient or misconfigured: count, then tell
            m["errors"] = int(m.get("errors", 0)) + 1
            if m["errors"] >= 5:
                return f"cannot read MR {target} ({type(e).__name__}); check the merge request yourself"
            return ""
        m["errors"] = 0
        project, iid = target.rsplit("!", 1)
        result = None
        if job:
            del self._merge_jobs[a.id]
            if job["target"] == target and job["sha"] == m["sha"]:
                result = job["result"]
        if state == "merged":
            wait["met"] = True
            at = mr.get("merge_commit_sha") or mr.get("squash_commit_sha") or mr.get("sha") or "unknown"
            return f"MR !{iid} ({project}) merged at {at}: deploy / verify as the task requires"
        if state == "closed":
            return f"MR {target} was closed without merge" + self._merge_tail(result)
        if state == "locked":
            return ""                          # GitLab is merging it right now
        head = str(mr.get("sha") or "")
        if head != m["sha"] and re.fullmatch(r"[0-9a-f]{40,64}", head) \
                and int(m.get("follows", 0) or 0) < MERGE_FOLLOWS:
            # A server rebase moved the head. Not a verdict: the gate re-reads the review evidence
            # and carries the SHIP over only when the MR's own diff is unchanged, else it refuses
            # and that refusal wakes the author. Bounded, so a head that keeps moving still wakes.
            m["history"] = (list(m.get("history") or []) + [f"{iso()} head {m['sha'][:12]} -> {head[:12]}"])[-MERGE_HISTORY:]
            m.update(sha=head, runs=0, follows=int(m.get("follows", 0) or 0) + 1)
            for k in ("obs", "pipeline", "first_run", "last_run", "delegate", "delegate_errors"):
                m.pop(k, None)             # a lead's merge-only card names the old head: its gate refuses it
            result = None
        if head != m["sha"]:
            return (f"MR {target}: the head moved to {head[:12] or 'an unknown commit'} (you waited on "
                    f"{m['sha'][:12]}); the review covers the old head, a new review is needed")
        if result is not None:
            return self._merge_result(a, wait, m, mr, result)
        if m.get("delegate"):
            return self._merge_delegated(a, wait, m)
        return self._merge_start(a, wait, m, mr)

    @staticmethod
    def _merge_tail(result: tuple[int, str] | None) -> str:
        return f"\nLast merge gate output (exit {result[0]}):\n{result[1]}" if result and result[1] else ""

    def _merge_obs(self, mr: dict, pipeline: str | None, prev: dict | None = None) -> dict:
        """What a re-run is measured against: the head pipeline of the MR and the pipeline the gate
        said it is queued behind, each reduced to ``active`` or its final status. A read that fails
        keeps the previous value: an unreadable pipeline is not a change."""
        head = mr.get("head_pipeline") or {}
        status = head.get("status")
        obs = {"mr": f"{head.get('id')}:{status if status in PIPELINE_DONE else 'active'}"}
        if pipeline:
            try:
                status = self.gitlab.get_pipeline(pipeline).get("status")
                obs["p"] = f"{pipeline}:{status if status in PIPELINE_DONE else 'active'}"
            except Exception:                  # noqa: BLE001
                obs["p"] = (prev or {}).get("p", f"{pipeline}:?")
        return obs

    def _merge_result(self, a: Attempt, wait: dict, m: dict, mr: dict, result: tuple[int, str]) -> str:
        rc, tail = result
        lines = [ln for ln in tail.splitlines() if ln.strip()]
        last = lines[-1] if lines else ""
        m["history"] = (list(m.get("history") or []) + [f"{iso()} exit {rc}: {last.strip()[:160]}"])[-MERGE_HISTORY:]
        queued = MERGE_QUEUED.match(last)
        if queued:
            m["pipeline"] = queued["target"]
            m["obs"] = self._merge_obs(mr, m["pipeline"], m.get("obs"))
            return ""                          # queued behind other work: nothing for a model to do
        rights = MERGE_RIGHTS.match(last)
        if rights and rc != 0 and rights["target"] == wait["target"]:
            return self._merge_to_lead(a, wait, m, result)
        if rc != 0 and merge_404(tail, wait["target"].rsplit("!", 1)[1]):
            return self._merge_no_access(a, wait, m, result)
        state = "is still open" if rc == 0 else f"failed (exit {rc})"
        return f"the merge gate for MR {wait['target']} {state} and did not merge it.{self._merge_tail(result)}"

    def _merge_no_access(self, a: Attempt, wait: dict, m: dict, result: tuple[int, str]) -> str:
        """The gate under this lane's identity got 404 for the merge request that the runner's own read
        just found open: the merge request exists, this identity cannot see its project. Not a vanished
        MR and not a merge to hand on: the lane needs access (a ``kind:ops`` card for the access
        owner). On a merge-only card the runner also leaves a note there, so the author's side quotes
        the cause if that card is closed anyway."""
        target = wait["target"]
        project = target.rsplit("!", 1)[0]
        user = self.agent.gitlab_username
        who = f"{self.agent.name}'s GitLab identity" + (f" (`{user}`)" if user else "")
        m["history"] = (list(m.get("history") or []) + [f"{iso()} {MERGER_NO_ACCESS}"])[-MERGE_HISTORY:]
        try:
            task = self.mesh.task(a.task_id)
            task = task.get("task", task) if isinstance(task, dict) else {}
            labels = [str(l.get("name") if isinstance(l, dict) else l) for l in (task or {}).get("labels") or []]
        except Exception:                      # noqa: BLE001 - the note is extra; the wake carries the cause
            labels = []
        merge_only = reviewer_merge.LABEL in labels
        if merge_only:
            self._comment(a.task_id, f"{NO_ACCESS_NOTE} {target} @{m['sha']}: {who} gets 404 for this merge "
                          f"request, which the runner reads as open: no access to {project} "
                          f"({MERGER_NO_ACCESS}).", key=f"merge-no-access|{a.id}|{m['sha']}")
        keep = "Do not close this merge-only card: reuse" if merge_only else "Reuse"
        return (f"{MERGER_NO_ACCESS}: the merge gate for MR {target} got 404 under {who}, while the runner "
                f"reads the merge request as open: this identity cannot see {project}. It is not a missing MR. "
                f"{keep} or file a `kind:ops` access card for the access owner to give "
                f"{user or 'this identity'} access to {project}, `wait_for on=card` on it, then declare "
                f"`wait_for on=merge` again.{self._merge_tail(result)}")

    def _merge_only_closed(self, card: str, lane: str, target: str, t: dict | None = None) -> tuple[str, str]:
        """(category, cause) when the merge-only card ``card`` is done or cancelled; ('', '') when it is
        open; raises when the card cannot be read. The cause is that card's last comment by its assignee
        (the lead closing it says why), else its last comment, bounded; comments that cannot be read
        leave the cause unnamed rather than hold the wake."""
        if t is None:
            t = self.mesh.task(card)
            t = t.get("task", t) if isinstance(t, dict) else None
        if not isinstance(t, dict) or t.get("id") != card:
            raise ValueError("card unavailable")
        cat = self.cats.category(t)
        if cat not in ("done", "cancelled"):
            return "", ""
        try:
            notes = [c for c in self.mesh.comments(card) or [] if str(c.get("body") or "").strip()]
        except MeshError:
            notes = []
        owner = str(t.get("assignee_id") or "")
        own = [c for c in notes if owner and str(c.get("author_id") or (c.get("author") or {}).get("id") or "") == owner]
        said = [c for c in own if not str(c.get("body") or "").lstrip().startswith("[runner]")]
        pick = (said or own or notes)[-1:]          # the lead's own words beat a runner note after them
        cause = " ".join(str(pick[0].get("body") or "").split()) if pick else ""
        if len(cause) > MERGE_ONLY_REASON_CHARS:
            cause = cause[:MERGE_ONLY_REASON_CHARS - 1] + "…"
        if any(NO_ACCESS_NOTE in str(c.get("body") or "") and target in str(c.get("body") or "") for c in notes):
            cause = f"({MERGER_NO_ACCESS}) " + cause
        return cat, cause or "no comment says why"

    def _merge_to_lead(self, a: Attempt, wait: dict, m: dict, result: tuple[int, str]) -> str:
        """Every gate check passed, but this lane's GitLab identity may not merge into the target
        (the gate's last line ``⛔ MERGE RIGHTS``: a protected branch, a Developer author). Waking the
        author spends a turn on a merge it cannot do. The merge goes to the
        card's nearest lead that this runner runs, as one merge-only card (``reviewer_merge``): the
        lead's runner runs the same gate under the lead's own env and checks its GitLab user before
        anything is merged. The author keeps sleeping on the merge request and wakes when it is
        merged, closed or moved, or when that card closes without the merge.

        '' = handed over, or a transient failure retried with the next gate run; else the wake text."""
        target = wait["target"]
        project, iid = target.rsplit("!", 1)

        def tell(why: str) -> str:
            m.pop("delegate_errors", None)
            return (f"the merge gate for MR {target} passed every check, but this lane's GitLab identity may "
                    f"not merge into its target, and {why}. A maintainer of {project} must merge it."
                    f"{self._merge_tail(result)}")

        def retry(why: str) -> str:
            m["delegate_errors"] = int(m.get("delegate_errors", 0) or 0) + 1
            return tell(why) if m["delegate_errors"] >= MERGE_ENV_RETRIES else ""

        try:
            task = self.mesh.task(a.task_id)
            task = task.get("task", task) if isinstance(task, dict) else None
            if not isinstance(task, dict) or task.get("id") != a.task_id:
                raise ValueError("card unavailable")
        except Exception as e:                 # noqa: BLE001
            return retry(f"the card could not be read to find its lead ({type(e).__name__})")
        labels = [str(l.get("name") if isinstance(l, dict) else l) for l in task.get("labels") or []]
        if reviewer_merge.LABEL in labels:
            # the lead may not merge either: the lead is woken here, and the note on this card is
            # what the author's wait reads (``_merge_delegated``); a note not written is retried
            if not self._comment(a.task_id, f"merge gate: ⛔ MERGE RIGHTS {target} @{m['sha']}: {self.agent.name}'s "
                                 f"GitLab identity may not merge into its target either. A maintainer of {project} "
                                 "must merge it.", key=f"merge-rights-lead|{a.id}|{m['sha']}"):
                return retry("the refusal could not be written on this merge-only card")
            return tell("this is a merge-only card already: it is not handed on again")
        try:
            leads, notes = self._lead_chain(task)
        except MeshError as e:
            return retry(f"the workspace agents could not be read ({e.status})")
        pick = None
        for lead in leads:
            ours = next((ag for ag in self.cfg.agents
                         if ag.name.casefold() == str(lead.get("name") or "").casefold()), None)
            if (ours is not None and ours.gitlab_username and lead.get("id")
                    and ours.name.casefold() != self.agent.name.casefold()):
                pick = (lead, ours)
                break
        if pick is None:
            return tell("no lead of this card is a lane of this runner with a GitLab identity"
                        + (f" ({'; '.join(notes)})" if notes else ""))
        lead, ours = pick
        req = {"key": reviewer_merge.request_key(a.task_id, project, iid, m["sha"]), "source_task": a.task_id,
               "project": project, "iid": iid, "sha": m["sha"], "reviewer_lane": ours.name,
               "reviewer_username": ours.gitlab_username, "reason": reviewer_merge.RIGHTS_REASON,
               "author_lane": self.agent.name, "author_family": ""}
        try:
            card = self._merge_only_card(task, req, str(lead["id"]))
        except (MeshError, reviewer_merge.Refused) as e:
            return retry(f"the merge-only card for {ours.name} could not be filed "
                         f"({e if isinstance(e, reviewer_merge.Refused) else e.status})")
        try:
            closed = self._merge_only_closed(card, ours.name, target)
        except Exception as e:                 # noqa: BLE001
            return retry(f"the merge-only card #{card[:8]} could not be read ({type(e).__name__})")
        if closed[0]:
            # This head was handed over before and that card closed without the merge. Handing it to
            # the same closed card again only wakes the author at once, on every re-arm, with no new
            # attempt by the lead: say why it closed, once, and how a new attempt starts.
            cat, cause = closed
            m.pop("delegate_errors", None)
            m["history"] = (list(m.get("history") or [])
                            + [f"{iso()} merge-only #{card[:8]} already {cat}"])[-MERGE_HISTORY:]
            self._comment(a.task_id, f"merge gate: MR {target} @{m['sha'][:12]}: the merge-only card #{card[:8]} "
                          f"({ours.name}) for this head is already {cat} without the merge; it is not handed on "
                          f"again. Cause: {cause}",
                          key=f"merge-only-closed|{a.id}|{card}")   # identity: this attempt, this card
            self.emit("merge_only_closed", a, target=target, sha=m["sha"], lane=ours.name, card=card, category=cat)
            return (f"the merge gate for MR {target} passed every check, but this lane's GitLab identity may not "
                    f"merge into its target, and the merge-only card #{card[:8]} ({ours.name}) for this head is "
                    f"already {cat} without the merge. Cause: {cause}\nRe-arming `wait_for on=merge` on this head "
                    f"hands nothing on while #{card[:8]} stays closed. Deal with the cause first (an access card: "
                    f"`wait_for on=card` on it); then move #{card[:8]} back to todo and declare `wait_for on=merge` "
                    "again, and the lead's gate runs anew.")
        m.pop("delegate_errors", None)
        m["delegate"] = {"card": card, "lane": ours.name, "lead_id": str(lead["id"]), "at": iso()}
        m["history"] = (list(m.get("history") or [])
                        + [f"{iso()} handed to {ours.name}: #{card[:8]}"])[-MERGE_HISTORY:]
        self._comment(a.task_id, f"merge gate: MR {target} @{m['sha'][:12]} passed every check, but this lane's "
                      f"GitLab identity may not merge into its target. The merge goes to {ours.name}: merge-only "
                      f"card #{card[:8]}, run under {ours.name}'s identity. This card keeps waiting on the merge "
                      "request and wakes when it is merged, or when that card closes without the merge.",
                      key=f"merge-to-lead|{a.id}|{req['key']}")
        self.emit("merge_to_lead", a, target=target, sha=m["sha"], lane=ours.name, card=card)
        log.info("%s: #%s merge of %s handed to %s: merge-only #%s", self.agent.name, a.task8, target,
                 ours.name, card[:8])
        return ""

    def _merge_only_card(self, task: dict, req: dict, lead_id: str) -> str:
        """The one merge-only card of ``req`` (stable key): found, or created and assigned to the lead.
        A found open card that lost its assignee is assigned again; a closed one is left as it is (its
        closure wakes the author with the lead's reason)."""
        project_id = str(task.get("project_id") or "")
        if not project_id:
            raise reviewer_merge.Refused("card-project-unknown")
        with reviewer_merge._serialized(str(self.cfg.state_dir / "reviewer-merge"), req["key"]):
            for t in self.mesh.find_tasks(project_id, req["key"]):
                found = reviewer_merge.parse_request(t.get("description"))
                if not found or found["key"] != req["key"]:
                    continue
                if found["reviewer_lane"].casefold() != req["reviewer_lane"].casefold():
                    raise reviewer_merge.Refused(f"merge-only #{t['id'][:8]} names {found['reviewer_lane']}")
                if t.get("assignee_id") != lead_id and self.cats.category(t) not in ("done", "cancelled"):
                    self.mesh.assign(t["id"], lead_id)
                return t["id"]
            todo = reviewer_merge.resolve_todo(self.mesh.statuses(project_id))
            made = self.mesh.create_task(project_id, reviewer_merge.card_fields(req, project_id, todo))
            if not made.get("id"):
                raise reviewer_merge.Refused("card-not-created")
            self.mesh.assign(made["id"], lead_id)
            return made["id"]

    def _merge_delegated(self, a: Attempt, wait: dict, m: dict) -> str:
        """The author's merge wait after the merge went to a lead: no gate runs on this side; the MR is
        observed by the caller (merged, closed, moved wake as before) and the lead's merge-only card
        here. It closed while the MR is still open: the lead did not merge, its comment says why. The
        lead's own gate said MERGE RIGHTS for this head (the lead's runner note on that card, written
        by the lead): nobody in the chain can merge, the author is told as well as the lead."""
        d = m["delegate"]
        card, lane = str(d.get("card") or ""), str(d.get("lane") or "the lead")
        target = wait["target"]
        try:
            t = self.mesh.task(card)
            t = t.get("task", t) if isinstance(t, dict) else None
            if not isinstance(t, dict) or t.get("id") != card:
                raise ValueError("card unavailable")
            cat, cause = self._merge_only_closed(card, lane, target, t)
            notes = [] if cat else self.mesh.comments(card)
        except Exception as e:                 # noqa: BLE001
            m["delegate_errors"] = int(m.get("delegate_errors", 0) or 0) + 1
            if m["delegate_errors"] >= MERGE_DELEGATE_READS:
                return (f"cannot read the merge-only card #{card[:8]} ({lane}) for MR {target} "
                        f"({type(e).__name__}); check it and the merge request yourself")
            return ""
        m.pop("delegate_errors", None)
        if cat:
            return (f"the merge-only card #{card[:8]} ({lane}) for MR {target} is {cat}, and the MR is "
                    f"still open. Cause: {cause}\nRe-arming `wait_for on=merge` on this head hands nothing on "
                    f"while #{card[:8]} stays closed: deal with the cause first, then move #{card[:8]} back to "
                    "todo and declare `wait_for on=merge` again.")
        lead_id = str(d.get("lead_id") or t.get("assignee_id") or "")
        # only a note of this hand-over: a card moved back to todo still carries the note of its earlier
        # attempt, and that one must not end the new wait at once (a minute of clock skew allowed)
        handed = parse_time(d.get("at"))
        floor = handed - dt.timedelta(minutes=1) if handed else None
        for c in notes if lead_id else ():
            hit = LEAD_RIGHTS_NOTE.match(str(c.get("body") or ""))
            author = str(c.get("author_id") or (c.get("author") or {}).get("id") or "")
            made = parse_time(c.get("created_at"))
            if floor and made and made < floor:
                continue
            if hit and hit["target"] == target and hit["sha"] == m.get("sha") and author == lead_id:
                return (f"the merge gate of {lane} on the merge-only card #{card[:8]} refused too: {lane}'s GitLab "
                        f"identity may not merge MR {target} into its target either. A maintainer of "
                        f"{target.rsplit('!', 1)[0]} must merge it; {lane} was woken on that card with the gate output.")
        return ""

    def _merge_start(self, a: Attempt, wait: dict, m: dict, mr: dict) -> str:
        """Start the next gate run when one is due ('' = not now, or a wake text)."""
        if self.paused():
            return ""                          # observation continues; the operator holds new merge effects
        runs = int(m.get("runs", 0) or 0)
        last = parse_time(m.get("last_run"))
        if runs:
            obs = self._merge_obs(mr, m.get("pipeline"), m.get("obs"))
            if obs == m.get("obs") and last and now() - last < dt.timedelta(minutes=self.cfg.merge_rerun_minutes):
                return ""
            started = parse_time(m.get("first_run"))
            if started and now() - started >= dt.timedelta(hours=self.cfg.merge_queue_hours):
                history = "\n".join(m.get("history") or [])
                return (f"the merge gate ran {runs} times for MR {wait['target']} and it is still queued after "
                        f"{self.cfg.merge_queue_hours:g} h. Re-arm with `wait_for on=merge` (not on=mr, which never runs "
                        f"the gate) once the cause is dealt with. Recent runs:\n{history}")
        order = self._merge_order_hold(a, m)
        if order is None:
            return ""                          # a predecessor is not merged: the wait stands, no gate run
        if order:
            return order
        try:
            env = self._fresh_env(reason="merge-gate")
        except Exception as e:                 # noqa: BLE001 - the lane's identity could not be built
            m["env_errors"] = int(m.get("env_errors", 0)) + 1
            if m["env_errors"] >= MERGE_ENV_RETRIES:
                return f"cannot run the merge gate for MR {wait['target']}: {str(e)[:200]}"
            return ""
        m.pop("env_errors", None)
        refusal = self._merge_only_refusal(a, wait, m, env)
        if refusal is None:
            return ""                          # the card could not be read just now: try again later
        if refusal:
            return refusal
        if self.paused():
            return ""                          # a token may have arrived during environment/identity reads
        m["runs"], m["last_run"] = runs + 1, iso()
        m.setdefault("first_run", m["last_run"])
        m["obs"] = self._merge_obs(mr, m.get("pipeline"), m.get("obs"))
        argv = self._merge_argv(wait["target"], m["sha"])
        job = {"result": None, "target": wait["target"], "sha": m["sha"]}

        def work() -> None:
            try:
                job["result"] = self._run_merge_command(argv, env)
            except Exception as e:             # noqa: BLE001 - a result is always recorded
                job["result"] = (-1, f"merge command crashed: {type(e).__name__}")

        job["thread"] = threading.Thread(target=work, name=f"merge-{a.task8}", daemon=True)
        self._merge_jobs[a.id] = job
        job["thread"].start()
        log.info("%s: #%s merge gate run %s for %s", self.agent.name, a.task8, m["runs"], wait["target"])
        return ""

    def _merge_order_hold(self, a: Attempt, m: dict) -> str | None:
        """The card's merge order before a gate run (``merge_order``): '' = none or met, None = held (the
        wait stands; ``m["order"]`` says by what), or a wake text when it can no longer be met or the card
        stays unreadable. Read fresh every time: a ``merge-after:`` line added or removed while the wait
        stands counts at the next run."""
        try:
            task = self.mesh.task(a.task_id)
            task = task.get("task", task) if isinstance(task, dict) else None
            if not isinstance(task, dict) or task.get("id") != a.task_id:
                raise ValueError("card unavailable")
            text = merge_order.description(task)
        except Exception as e:                 # noqa: BLE001 - unreadable: never assumed without an order
            m["order_errors"] = int(m.get("order_errors", 0) or 0) + 1
            if m["order_errors"] >= MERGE_ENV_RETRIES:
                return (f"cannot read the card to check its merge order ({type(e).__name__}); the merge gate "
                        "did not run. Declare `wait_for on=merge` again once the card reads.")
            return None
        m.pop("order_errors", None)
        order = merge_order.refs(text, m.get("after"))
        state, why = merge_order.evaluate(order, self.mesh, self.gitlab, self.cats) if order else (merge_order.MET, "")
        if state != merge_order.MISSING:
            m.pop("order_missing", None)
        if state == merge_order.MET:
            if m.pop("order", None):
                log.info("%s: #%s merge order met (%s): the merge gate may run", self.agent.name, a.task8, why)
            return ""
        if state == merge_order.MISSING:
            m["order_missing"] = int(m.get("order_missing", 0) or 0) + 1
            if m["order_missing"] >= MERGE_ENV_RETRIES:
                state = merge_order.BROKEN
        if state == merge_order.BROKEN:
            m.pop("order", None)
            return (f"merge order: {why}. The merge gate did not run and will not while the card names it: "
                    "the card's lead corrects or removes the `merge-after:` line, then declare `wait_for on=merge` "
                    "again.")
        if m.get("order") != why:
            log.info("%s: #%s merge gate held by the merge order: %s", self.agent.name, a.task8, why)
            m["order"] = why
        return None

    def _merge_only_refusal(self, a: Attempt, wait: dict, m: dict, env: dict) -> str | None:
        """A merge-only card (reviewer_merge) runs the gate only for the head it names and only
        under the reviewer it names: the lane's /user is read with the same fresh env the gate
        gets, before anything is merged. '' = not such a card, or all matches; None = the card
        could not be read yet (retry)."""
        try:
            task = self.mesh.task(a.task_id)
            task = task.get("task", task) if isinstance(task, dict) else None
            if not isinstance(task, dict) or task.get("id") != a.task_id or not isinstance(task.get("labels"), list):
                raise ValueError("card unavailable")      # absent, foreign or partial answer: unreadable, never "ordinary"
            text = merge_order.description(task)          # Mesh leaves an empty one out; one not sent is unreadable
        except Exception as e:                 # noqa: BLE001
            # Not a refusal: an ordinary merge wait must not depend on this read. The run is only
            # deferred (the card might be merge-only, and then its identity is checked first);
            # a read that keeps failing wakes the agent like an unbuildable env does.
            m["task_errors"] = int(m.get("task_errors", 0)) + 1
            if m["task_errors"] >= MERGE_ENV_RETRIES:
                return f"cannot read the card to check the merge request ({type(e).__name__}); not merging"
            return None
        m.pop("task_errors", None)
        labelled = reviewer_merge.LABEL in [str(l.get("name") if isinstance(l, dict) else l) for l in task.get("labels") or []]
        if not labelled and reviewer_merge.MARKER not in text:
            return ""
        if not labelled:
            return "merge-only request block without the merge-only label; not merging"
        req = reviewer_merge.parse_request(text)
        if req is None:
            return "merge-only card without a valid request block; not merging"
        if f"{req['project']}!{req['iid']}" != wait["target"] or req["sha"] != m["sha"]:
            return (f"merge-only card is for {req['project']}!{req['iid']} @{req['sha'][:12]}, "
                    f"the wait names {wait['target']} @{str(m['sha'])[:12]}; not merging")
        if str(req["reviewer_lane"]).casefold() != self.agent.name.casefold():
            return f"merge-only card names reviewer {req['reviewer_lane']}, this lane is {self.agent.name}; not merging"
        expected = self.agent.gitlab_username      # the lane's own config, never the card's editable copy
        if not expected or str(req["reviewer_username"]).casefold() != expected.casefold():
            return "merge-only request names a GitLab user other than this lane's configured one; not merging"
        try:
            reviewer_merge.check_identity(env, {**req, "reviewer_username": expected}, self.cfg.gitlab_url)
        except reviewer_merge.Refused as e:
            return f"merge-only identity check failed ({e}); not merging"
        return ""

    def _merge_argv(self, target: str, sha: str) -> list[str]:
        project, iid = target.rsplit("!", 1)
        values = {"{target}": target, "{project}": project, "{iid}": iid, "{sha}": sha}
        argv = []
        for part in self.cfg.merge_command:
            for key, value in values.items():
                part = part.replace(key, value)
            argv.append(part)
        return argv

    def _run_merge_command(self, argv: list[str], env: dict) -> tuple[int, str]:
        """(exit code, last lines of stdout+stderr in order); -1 = could not run or timed out.
        No shell, no stdin, own process group killed whole on timeout."""
        try:
            proc = subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                    stderr=subprocess.STDOUT, bufsize=0, env=env,
                                    cwd=self.cfg.merge_command_cwd, start_new_session=True)
        except (OSError, ValueError) as e:
            return -1, f"could not run the merge command: {type(e).__name__}: {getattr(e, 'strerror', '') or e}"[:300]
        tail: collections.deque = collections.deque(maxlen=MERGE_TAIL_LINES)
        reader = threading.Thread(target=_drain_tail, args=(proc.stdout, tail), daemon=True,
                                  name="merge-output")
        reader.start()
        minutes = self.cfg.merge_timeout_minutes
        try:
            proc.wait(timeout=minutes * 60)
        except subprocess.TimeoutExpired:
            interrupt_group(proc.pid, signal.SIGKILL)
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                pass
            reader.join(5)
            if not reader.is_alive():
                proc.stdout.close()
            return -1, _clip(tail) + f"\n[the merge command was killed after {minutes:g} min]"
        reader.join(5)             # a descendant that left the group may hold the pipe: take what we have
        if not reader.is_alive():
            proc.stdout.close()
        return proc.returncode, _clip(tail)

    def _wait_cycle(self, a: Attempt, wait: dict) -> str:
        """A ``card`` wait whose target card is itself waiting on this agent (a decision from
        it, or this card closing) never ends: the other side waits for a word this side can
        only give by working, and every card behind the pair stands with it. The card-waiter
        is woken once per cycle to do its part; the decision-waiter wakes on its comment.

        "Once per cycle" is durable and per card, not per wait: every told cycle signature (the
        other card and what its wait asks) is kept in the task-wide store mark ``CYCLE_TOLD`` (the
        last ``CYCLE_TOLD_KEEP``). A card wait declared again after the notice, by the same or a fresh
        session or by the agent the card was reassigned to, after a restart or a replay, is not woken again for a told signature
        (``cycle_wake_suppressed``), also when the other side returns to an earlier question; a
        question not told before is a new signature and wakes once. ``True`` is a wait told
        before signatures existed: it stays told."""
        if wait.get("kind") != "card" or not wait.get("target") or wait.get("cycle_told") is True:
            return ""
        found = self._waiting_on_me(a, str(wait["target"]))
        if not found:
            return ""
        other, w = found
        sig = cycle_signature(str(wait["target"]), other.task_id, w)
        if wait.get("cycle_told") == sig:
            return ""                            # this wait already holds this cycle's notice
        wait["cycle_told"] = sig
        if sig in self._told_cycles(a.task_id)[1]:
            self.store.event(a.id, "cycle_wake_suppressed", f"#{wait['target']} {sig}")
            self.emit("cycle_wake_suppressed", a, target=str(wait["target"]), other=other.agent, signature=sig)
            log.info("%s: #%s card wait on #%s kept: the same wait cycle was already told (%s)",
                     self.agent.name, a.task8, wait["target"], sig)
            return ""
        return (f"wait cycle: #{wait['target']} ({other.agent}) is itself waiting on you "
                f"({str(w.get('line') or w.get('kind'))[:160]}). Your wait for it to close can never "
                f"end. Do your part of the work now, and if you then need its answer, wait with "
                f"`ask_agent to={other.agent}` instead of waiting on card #{wait['target']}.")

    def _told_cycles(self, task_id: str) -> tuple[str | None, list]:
        """The task-wide ``CYCLE_TOLD`` mark: its raw value (None when absent) and the told signatures."""
        got = self.store.mark(TASK_WIDE, task_id, CYCLE_TOLD)
        if got is None:
            return None, []
        try:
            told = json.loads(got[0])
        except ValueError:
            told = None
        if not isinstance(told, list):
            told = [got[0]] if got[0] else []
        return got[0], told

    def _claim_cycle(self, a: Attempt, sig: str) -> bool | None:
        """Record ``sig`` among this card's told cycles: True = newly told (wake), False = told
        before (no wake), None = the mark kept moving under us (decide on the next check). The
        mark is task-wide: a card reassigned to another agent keeps what it was already told.
        Called inside the wake's transaction, so it is kept only together with the wake."""
        for _ in range(3):
            raw, told = self._told_cycles(a.task_id)
            if raw is None:
                if self.store.add_mark(TASK_WIDE, a.task_id, CYCLE_TOLD, json.dumps([sig])):
                    return True
                continue
            if sig in told:
                return False
            if self.store.compare_mark(TASK_WIDE, a.task_id, CYCLE_TOLD, raw,
                                       json.dumps([*told, sig][-CYCLE_TOLD_KEEP:])):
                return True
        return None

    def _waiting_on_me(self, a: Attempt, target8: str) -> tuple[Attempt, dict] | None:
        """The other side's waiting attempt on ``target8`` when it waits on this agent (a decision
        from it) or on this card (closing), else None."""
        me = {str(h).casefold() for h in (self.agent.name, (self.me or {}).get("name"), (self.me or {}).get("slug")) if h}
        for other in self.store.waiting_on_task(target8):
            w = other.wait or {}
            if other.agent == self.agent.name and other.task_id == a.task_id:
                continue
            if ((w.get("kind") == "decision" and str(w.get("handle") or "").casefold() in me)
                    or (w.get("kind") == "card" and str(w.get("target") or "") == a.task8)):
                return other, w
        return None

    def resume_ready(self, room: int) -> int:
        if self.paused() or time.monotonic() < self._starts_paused_until or self._outage_paused():
            return room                       # a limit error: do not burn resumes either
        if self.host_hold() or not self.ramp.open():
            return room
        ready = self.store.by_state(self.agent.name, ("ready",))
        weight = {a.task_id: self._ramp_weight(a.task_id, resuming=True) for a in ready}
        ready.sort(key=lambda a: -weight[a.task_id])     # a wait root resumes first; stable otherwise
        for a in ready:
            if room <= 0:
                break
            if self.paused() or not self.ramp.open():    # a pause that arrived meanwhile, or the ramp spaces starts
                break
            self._between()
            self._recheck_checkpoint_quarantine(a)
            if time.monotonic() < max(self._quarantine.get((a.id, "resume"), 0), self._resume_hold_until(a)):
                continue
            if self._branch_blocked(a) or self._maintenance_held(a):
                continue
            if not self.ramp.ready(a.task_id, weight[a.task_id]):
                continue                      # the ramp keeps the next slot for a heavier wait root
            before = self.store.active_count(self.agent.name)
            self._guard(a, "resume", self._resume_one)
            if self.store.active_count(self.agent.name) > before:
                room -= 1
        return room

    def _recheck_checkpoint_quarantine(self, a: Attempt) -> None:
        """One ordinary admission after this exact failed suspension was repaired.

        Released journals are written only after replay verification and lease
        return. Manifests bind new captures (including failures before the first
        journal) to the attempt's generation; partial captures keep their IDs.
        This removes only the exception backoff, never any admission/native gate.
        """
        key = (a.id, "resume")
        held = self._checkpoint_quarantine.get(key)
        if not held or held["deadline"] != self._quarantine.get(key):
            return
        if (a.state != "ready" or a.agent != self.agent.name
                or held["attempt"] != a.id or held["generation"] != workspace_requests.generation(a)
                or not held["sources"] or held["sources"] != sorted(a.workspaces)
                or group_alive(a.pid, a.stamp) or self.pool.leased_to(a.id)):
            return
        rows = self.pool._checkpoint_rows(a.id)
        if (not rows or any(r["phase"] != "released" for r in rows)
                or sorted(r["source"] for r in rows) != held["sources"]
                or any(held["checkpoints"].get(r["repo"], r["checkpoint"]) != r["checkpoint"] for r in rows)
                or set(held["checkpoints"]) - {r["repo"] for r in rows}):
            return
        try:
            for row in rows:
                data = self.pool._checkpoints().read(Path(row["checkpoint"]))
                meta = data.get("metadata", {})
                if (meta.get("checkpoint_generation") != held["generation"]
                        or meta.get("attempt") != a.id or meta.get("task") != a.task_id
                        or meta.get("repo") != row["repo"] or data.get("source") != row["source"]):
                    return
        except (WorkspaceError, OSError, ValueError, TypeError):
            return
        del self._checkpoint_quarantine[key]      # consume before re-entering admission
        self._quarantine.pop(key, None)
        self._errors.pop(key, None)
        # _resume_one also backs off this same suspension exception. Preserve a
        # newer admission hold if another reason has superseded that failure.
        if held["resume_hold"] is not None and self._resume_hold.get(a.id) == held["resume_hold"]:
            self._clear_resume_hold(a.id)
        self.store.event(a.id, "checkpoint_quarantine_recheck", json.dumps({
            "step": "resume", "generation": held["generation"], "cause": held["cause"],
            "checkpoints": [r["checkpoint"] for r in rows]}))

    def _branch_blocked(self, a: Attempt) -> bool:
        """The resume waits for the live attempt whose slot has its branch checked out. A cheap store
        check per tick, no git: the wait ends when that attempt ends or releases the slot (and is
        re-examined after TASK_HOLD_SECONDS, in case the holder moved to another branch)."""
        wait = self._branch_wait.get(a.id)
        if wait is None:
            return False
        holder, path, recheck = wait
        if time.monotonic() < recheck and self.pool.attempt_holds_slot(holder, path):
            return True
        del self._branch_wait[a.id]
        return False

    def _hold_for_branch(self, a: Attempt, exc: BranchInUse) -> None:
        """The branch to restore is checked out elsewhere: a hold, not a failed resume."""
        if exc.live:
            self._branch_wait[a.id] = (exc.holder_attempt, exc.holder_path,
                                       time.monotonic() + TASK_HOLD_SECONDS)
        else:
            self._set_resume_hold(a, time.monotonic() + GATE_HOLD_SECONDS, str(exc)[:200])
        self._log_hold("resume", a.task8, str(exc), episode="resume branch")

    def _legacy_handoff_ready(self, a: Attempt, route: str) -> bool:
        intent = ((a.wait or {}).get("interactive_prompt_intent") or {}) if a else {}
        return (a is not None and not a.pid and a.state == "ready" and route == "codex"
                and (route == self.agent.harness or route in self.alt_adapters)
                and intent.get("workspaces") == list(a.workspaces)
                and (a.harness == "claude" and a.session_id == intent.get("session_id")
                     or a.harness == route and not a.session_id)
                and delivery_recovery.proven_legacy_unsent(
                    interactive.agent_dir(self.cfg.state_dir, self.agent.name), a.id, intent)
                and delivery_recovery.legacy_writer_stopped(
                    interactive.agent_dir(self.cfg.state_dir, self.agent.name), a.id, intent,
                    self.agent.name, self._tmux))

    def _release_legacy_gate(self, a: Attempt) -> bool:
        # The old native writer is proven absent first. Keep an uncertain release
        # durable: a timeout must not erase the only pointer to its reservation.
        before = self.store.mark(self.agent.name, a.task_id, "gate")
        if not before or not before[0]:
            return True
        gate = self._gate_of(a)
        if not isinstance(gate, dict) or not gate:
            return False
        if not self._turn_end(a.task_id, a.mode, a, gate, "legacy-unsent-handoff", require_confirmation=True):
            return False
        if self.store.mark(self.agent.name, a.task_id, "gate") != before:
            return False
        self.store.mark(self.agent.name, a.task_id, "gate", "")
        return True

    def _resume_one(self, a: Attempt) -> None:
        if a.mode == source_review.MODE:
            # A source unit is one bounded execution. A crash/ambiguous launch
            # must be inspected, never resumed as a delivery owner's task turn.
            unit = source_review.unit_for(self, a.task_id, a)
            if unit:
                self.store.mark(self.agent.name, a.task_id, source_review.mark_key(unit), "interrupted")
            self._finish(a, "failed", "interrupted source review; requires explicit revalidation")
            return
        if self._maintenance_held(a):
            return
        # One answer admits ONE resume: the decision id is claimed the first time a gate
        # check of this resume needs it, and both checks below share that single answer.
        gate_admitted: list[str] = []

        def gate_held(t: dict | None) -> bool:
            if not (self.agent.policy.human_gate and t and t.get("human_gate")):
                return False
            if not gate_admitted:
                gate_admitted.append(self._gate_decision_for(t, consume=True, attempt_id=a.id))
            return not gate_admitted[0]
        task = self._task(a.task_id)
        if not self._still_ours(task, a.mode):
            self._note_ownership_loss(a, task)
            self._retire_proven_unsent_intent(a)
            self._finish(self.store.get(a.id) or a, "completed", "task left the agent before resuming")
            return
        if label := self._park_label(task):
            # the start path holds a parked card; a ready attempt (NEXT, reprompt, wake) must not bypass it
            self._retire_proven_unsent_intent(a)
            self._park(self.store.get(a.id) or a, task, label, "resume")
            return
        if self._late_outcome(a, task):
            return                               # the late command settled the turn: no correction on a dead lease
        if not a.wait.get("quota_wait_rejected") and self._schedule_hold_reason(a, task):
            # someone's future start_after: a ready attempt (NEXT, reprompt, wake) must not bypass it. The
            # gate owner's answer still has its one turn (the shared ``gate_held`` claim), as at the start;
            # the quota-rejected resume keeps its own policy check below.
            owner = bool(self.agent.policy.human_gate and task.get("human_gate")) and gate_held(task) is False
            if held := self._schedule_hold_reason(a, task, owner_turn=owner):
                self._retire_proven_unsent_intent(a)
                self._schedule_hold(self.store.get(a.id) or a, task, held, "resume")
                return
        if a.wait.get("quota_wait_rejected"):
            # Removing our obsolete quota date grants no exemption from a
            # person's schedule, human gate, labels or other ordinary policy.
            plain = dict(task)
            if (task.get("checked_out_by") == self.agent_id
                    and task.get("checkout_session_id") == a.id and a.checkout.get("token")):
                plain["checked_out_by"] = None
            if gate_held(plain) is False and plain.get("human_gate") and self.agent.policy.human_gate:
                plain["_gate_decision"] = gate_admitted[0]   # the answer's one turn, shared below
            reason = static_skip_reason(plain, self.agent.policy, now())
            if reason:
                self._release_gate(a, "quota-wait-policy-held")
                self._release_checkout(a)
                self._suspend_held_ready(a)
                self._set_resume_hold(a, time.monotonic() + GATE_HOLD_SECONDS, reason)
                self._log_hold("resume", a.task8, reason)
                return
        scope = self.store.mark(self.agent.name, a.task_id, RECEIPT_KEY)
        prior_scope = recorded_scope(scope[0] if scope else None, a.id)
        was_metadata = prior_scope == "metadata-only"
        if prior_scope and gate_held(task):
            self._release_gate(a, "human-held")
            self._release_checkout(a)
            self._suspend_held_ready(a)
            self._set_resume_hold(a, time.monotonic() + GATE_HOLD_SECONDS, "waiting for a human decision")
            return
        if disk_reason := self.pool.disk_hold():
            # Existing leases do not grant permission to start below the floor.
            # Only finish already verified releases; never capture an unjournaled
            # repository here. Verification retains its separate scratch budget.
            try:
                journal = self.pool._checkpoint_rows(a.id)
                verified = {r["repo"] for r in journal if r["phase"] in ("verified", "releasing")}
                leased = {r["pool"].split("/", 1)[1] for r in self.pool.rows()
                          if r["attempt"] == a.id and r["state"] == "leased"}
                if verified and leased <= verified:
                    if group_alive(a.pid, a.stamp):
                        raise WorkspaceError("checkpoint: writer group still alive")
                    self._suspend_workspaces(a, "resume")
            finally:
                self._disk_hold_attempt(a, reason=disk_reason)
            return
        if a.wait and self.effects.pending_cleanup(a.wait):
            wait = dict(a.wait)                  # an earlier wake could not undo its side effects
            if wait.get("server_observed") is True:
                try:
                    final = self._settle_wait_resolve(a, str(wait.get("mesh_wait_id") or ""))
                except Exception as e:                   # noqa: BLE001 - unknown is never taken for final
                    final = False
                    log.warning("%s: #%s Mesh wait resolve before edge cleanup failed, edge kept: %r",
                                self.agent.name, a.task8, e)
                if not final:
                    # The wait ends before its edge goes (``_end_on_wake``): until its resolve is final
                    # the edge stays and the resume waits for the next tick. Bounded: every send counts
                    # as a try, whatever it returns or raises, and the resolve is final after
                    # ``WAIT_RESOLVE_TRIES`` of them.
                    log.info("%s: #%s resume waits for the resolve of Mesh wait %s before removing its edge",
                             self.agent.name, a.task8, str(wait.get("mesh_wait_id"))[:8])
                    return
            self.effects.on_end(a, wait, "resuming", close_request=False)
            self.store.update(a, wait=wait)
        if a.mode == "review" and (unstartable := self._unstartable_hold(task, self._comments(a.task_id))):
            self._suspend_held_ready(a)
            self._set_resume_hold(a, time.monotonic() + GATE_HOLD_SECONDS, unstartable)
            return                               # the gate keeps refusing this review: noticed, not retried
        if reason := self._assignment_scope_reason(task, a.mode, publish=True):
            self._set_resume_hold(a, time.monotonic() + GATE_HOLD_SECONDS, reason)
            self._log_hold("resume", a.task8, reason)
            return                               # preserve this attempt's leases and session
        if not metadata_only(task, a.mode) and self._repo_preflight_refused(
                a, task, time.monotonic() + GATE_HOLD_SECONDS, resume=True):
            return                               # before any Mesh checkout or model turn
        held = self._resume_human_hold(a, task)
        if not held and task.get("human_gate"):
            held = self._resume_gate_first(a, task)
        if held:
            # the start gate's standing refusal for a person's decision: no env build (secrets, tool config) and no
            # gate run until the card changes, not one of each every GATE_HOLD_SECONDS
            self._release_gate(a, "human-held")
            self._release_checkout(a)
            self._suspend_held_ready(a)
            self._set_resume_hold(a, time.monotonic() + GATE_HOLD_SECONDS, held)
            self._log_hold("resume", a.task8, held)
            return
        try:
            env = self._fresh_env(a.task_id, reason="resume")
        except TaskEnvHeld as exc:
            self._hold_task_env(a, str(exc), ("ready",))
            return
        if not self._launch_ready(a, env, ("ready",)):
            return
        retry = (a.wait or {}).get("interactive_prompt_intent") or {}
        scope_recovery = (a.wait or {}).get("unsent_scope_recovery") if not retry else None
        if scope_recovery and not self._restored_unsent_ready(a):
            self._set_resume_hold(a, time.monotonic() + GATE_HOLD_SECONDS, "restored workspace scope pending")
            return
        legacy_candidate = (retry.get("harness") == "claude" and self._routed_harness == "codex"
                            and retry.get("retryable") and not self._quota_admission_required(a))
        if legacy_candidate and (not self._legacy_handoff_ready(a, self._routed_harness)
                                 or not self._release_legacy_gate(a)):
            self._set_resume_hold(a, time.monotonic() + GATE_HOLD_SECONDS,
                                  "legacy unsent writer or reservation is not proven stopped")
            self._log_hold("resume", a.task8, "legacy unsent writer or reservation is not proven stopped")
            return
        writer = self._local_writer(a.task_id)
        if writer:
            self._resume_hold[a.id] = time.monotonic() + GATE_HOLD_SECONDS
            self._log_hold("resume", a.task8, writer, episode="writer")
            return
        for feed in (1, 2):
            reason, gate = self._gate("reserve", a.task_id, a.mode, a, require_capacity=bool(legacy_candidate or scope_recovery))
            if not reason:
                if not a.checkout.get("token") and not self._acquire(a):
                    self._turn_end(a.task_id, a.mode, a, gate, "not-started")
                    self._set_resume_hold(a, time.monotonic() + GATE_HOLD_SECONDS, "checkout refused")
                    return
                a = self.store.get(a.id) or a
                reason, gate = self._gate("admit", a.task_id, a.mode, a, gate, require_capacity=bool(legacy_candidate or scope_recovery))
            if not (reason and feed == 1 and overflow_requested(gate)):
                break
            self._turn_end(a.task_id, a.mode, a, gate, "held")
            if a.checkout.get("token"):            # the next feed checks the card out again
                self._release_checkout(a)
            a = self.store.get(a.id) or a
            self._log_hold("resume", a.task8, reason)
            self._lift_overflow_hold(a.task_id)
            log.info("%s: #%s slot table full on its profile; overflow fed now", self.agent.name, a.task8)
        if reason:
            self._turn_end(a.task_id, a.mode, a, gate, "held")
            if a.checkout.get("token"):            # nobody heartbeats a held checkout
                self._release_checkout(a)
            self._note_resume_human_hold(a, task, reason, gate)
            self._set_resume_hold(a, time.monotonic() + GATE_HOLD_SECONDS, reason)
            if reason in CAPACITY_CLASS_REASONS:
                self._capacity_resume.add(a.id)
            else:
                self._capacity_resume.discard(a.id)
            self._suspend_held_ready(a)
            self._log_hold("resume", a.task8, reason)
            if a.mode == "review":
                self._review_gate_refused(task, reason)      # counted like a refused feed: one notice, then left alone
            return
        if a.mode == "review":
            self.store.mark(self.agent.name, a.task_id, "review_gate_hold", "")
        self._clear_hold_log(a.task8, "resume")
        self._resume_hold_reason.pop(a.id, None)
        self._resume_gate_hold.pop(a.id, None)
        self._remember_gate(a, gate)
        # Reserve may have switched the lane's route since the pre-gate environment read (a quota
        # restore, an allowed account): the launch follows the active record at the moment of the
        # start, never the one read before the gate.
        try:
            env = self._fresh_env(a.task_id, reason="resume")
        except TaskEnvHeld as exc:
            self._hold_task_env(a, str(exc), ("ready",))
            return
        except (RuntimeError, OSError, subprocess.SubprocessError):
            self._release_gate(a, "quota-route-environment-unavailable")
            self._release_checkout(a)
            self._set_resume_hold(a, time.monotonic() + GATE_HOLD_SECONDS, "quota route environment unavailable")
            raise
        if self._neurohub_route_changed(a, env):
            self._hold_task_env(a, NEUROHUB_ROUTE_CHANGED, ("ready",))
            return
        try:
            text_only = self._neurohub_text_scope(a, self._task(a.task_id), env)
        except (TaskEnvHeld, MeshError) as exc:
            self._hold_task_env(a, str(exc), ("ready",))
            return
        if text_only:
            self.store.mark(self.agent.name, a.task_id, RECEIPT_KEY,
                            json.dumps({"attempt": a.id, "scope": "neurohub-text"}))
        restored = []
        fresh_paths: list[str] = []
        prior_workspaces = list(a.workspaces)
        try:
            blocked = self._auth_blocked(a, env)
            if blocked:
                self._authentication_failed(a, blocked, current_route=True)
                return
            if prior_scope:
                task = self._task(a.task_id)  # the checkout may have changed the request scope
                if not self._still_ours(task, a.mode):
                    self._note_ownership_loss(a, task)
                    self._finish(a, "completed", "task left the agent before resuming")
                    return
                if gate_held(task):
                    self._release_gate(a, "human-held")
                    self._release_checkout(a)
                    self._suspend_held_ready(a)
                    self._set_resume_hold(a, time.monotonic() + GATE_HOLD_SECONDS, "waiting for a human decision")
                    return
            if a.turns - self.store.auth_turns(a.id) >= self.cfg.max_turns:
                # An auth failure after real work can exhaust the existing cap.
                # Clearing auth restores admission, never another product budget.
                if a.mode == "work":
                    self._turn_cap(a, task)
                else:
                    self._give_up(a, task, f"stopped after {a.turns} turns on this task")
                return
            journal = self.pool._checkpoint_rows(a.id)
            normal_rows = self.pool.rows() if not journal else []
            normal_leased_rows = [r for r in normal_rows
                                  if r["attempt"] == a.id and r["state"] == "leased"]
            normal_leased_paths = {r["path"] for r in normal_leased_rows}
            normal_held_paths = {r["path"] for r in normal_rows
                                 if r["attempt"] == a.id and r["state"] == "held"}
            normal_leased_repos = {r["pool"].split("/", 1)[1] for r in normal_leased_rows}
            normal_configured_repos = {r.name for r in self.lane_repos}
            needs_normal_admission = (
                not a.workspaces
                or bool(normal_held_paths.intersection(a.workspaces))
                or (bool(normal_held_paths) and (
                    set(a.workspaces) != normal_leased_paths
                    or normal_leased_repos != normal_configured_repos
                    or len(normal_leased_rows) != len(normal_configured_repos)
                ))
            )
            if journal and any(r["phase"] != "active" for r in journal):
                # Finish an interrupted release even below the disk floor: verified
                # checkpoints make returning source slots safe and may free space.
                # restore() checks the floor before fresh leases or replay writes.
                journal_repos = {r["repo"] for r in journal}
                leased_repos = {r["pool"].split("/", 1)[1] for r in self.pool.rows()
                                if r["attempt"] == a.id and r["state"] == "leased"}
                if (any(r["phase"] in ("verified", "releasing") for r in journal)
                        or leased_repos - journal_repos):
                    if group_alive(a.pid, a.stamp):
                        raise WorkspaceError("checkpoint: writer group still alive")
                    self._suspend_workspaces(a, "resume")
                journal = self.pool._checkpoint_rows(a.id)
                # The restore inventory is the journal's, fixed when the attempt was admitted; a
                # repository the lane gained since is attached after the restore by
                # _admit_lane_repos. Anything ambiguous (extra/unknown repo, snapshot disagreeing
                # with the journal, a lease outside the journal) stays fail-closed.
                expected_repos = {r["repo"] for r in journal}
                configured = {r.name for r in self.lane_repos}
                if (len(expected_repos) != len(journal) or not expected_repos
                        or expected_repos - configured
                        or sorted(a.workspaces) != sorted(r["source"] for r in journal)):
                    raise InventoryError("checkpoint: incomplete repository inventory; leases retained")
                held_now = {r["pool"].split("/", 1)[1] for r in self.pool.rows()
                            if r["attempt"] == a.id and r["state"] == "leased"}
                if any(self.pool.full(name) for name in expected_repos - held_now):
                    # restore() would lease fresh slots and fail on a full pool: three failures
                    # quarantine the resume. Hold it like a start does, without an error.
                    self._release_gate(a, "workspace-admission-held")
                    self._release_checkout(a)
                    self._set_resume_hold(a, time.monotonic() + GATE_HOLD_SECONDS, "no free worktree")
                    self._log_hold("resume", a.task8, "no free worktree", episode="resume workspace")
                    return
                try:
                    paths, restored = self.pool.restore(a.id, expected_repos=expected_repos)
                except RestoreRefused as e:
                    self._restore_refused(a, e)
                    raise
                self._restore_succeeded(a)
                # Native sessions cannot promise cwd migration. Only a proven same-path restore
                # of this attempt's own session keeps it (the spawn still checks that the
                # harness knows the session), or a moved one whose launch refuses the old paths
                # (path guard); anything else starts fresh with the old context carried into
                # the prompt, and the reason is recorded.
                keep, reason = self._restore_session_verdict(a, paths, restored)
                self.store.event(a.id, "restore_session", json.dumps(
                    {"task": a.task_id, "lane": self.agent.name, "attempt": a.id, "turn": a.turns + 1,
                     "intent": "resume" if keep else "start", "reason": reason,
                     "workspaces": len(paths)}))
                moved_marks: dict[str, str] = {}
                if reason == "workspace_restore_moved":
                    moved_marks, count = self._moved_marks(a, paths)
                    self.store.event(a.id, "workspace_moved", json.dumps({"count": count}))
                # the guard's map and the kept session land together: never a kept session without it
                self.store.update_with_marks(a, moved_marks, workspaces=paths,
                                             session_id=a.session_id if keep else "", pid=0, stamp="")
                self.store.db.execute("UPDATE workspace_checkpoints SET phase='active' "
                                      "WHERE owner=? AND attempt=?", (self.pool.owner, a.id))
            elif not journal and needs_normal_admission:
                owned = [r for r in self.pool.rows() if r["attempt"] == a.id]
                if not (text_only or (was_metadata and metadata_only(task, a.mode) and not owned)):
                    # Fence the code transition before the first lease. A crash or
                    # label toggle cannot turn partially leased work back into metadata.
                    self.store.mark(self.agent.name, a.task_id, RECEIPT_KEY,
                                    json.dumps({"attempt": a.id, "scope": "workspace"}))
                    held_paths = {r["path"] for r in owned if r["state"] == "held"}
                    leased = [r for r in owned if r["state"] == "leased"]
                    by_repo = {r["pool"].split("/", 1)[1]: r for r in leased}
                    configured = {r.name for r in self.lane_repos}
                    listed = set(a.workspaces)
                    active_paths = {r["path"] for r in leased}
                    if (len(by_repo) != len(leased) or set(by_repo) - configured
                            or any(r["state"] not in ("leased", "held") for r in owned)
                            or listed - active_paths - held_paths):
                        raise WorkspaceError("workspace transition: existing leases require operator review")
                    # Held paths remain ledger evidence, never admitted workspaces.
                    if listed & held_paths:
                        self.store.update(a, workspaces=sorted(listed - held_paths))
                        a = self.store.get(a.id)
                    if (self.pool.disk_hold() or any(self.pool.full(r.name) for r in self.lane_repos
                                                    if r.name not in by_repo)):
                        self._release_gate(a, "workspace-admission-held")
                        self._release_checkout(a)
                        self.store.update(a, pid=0, stamp="")
                        self._set_resume_hold(a, time.monotonic() + GATE_HOLD_SECONDS, "workspace admission held")
                        return
                    paths = []
                    for repo in self.lane_repos:
                        if repo.name in by_repo:
                            paths.append(by_repo[repo.name]["path"])
                        else:
                            path = str(self.pool.lease(a.id, repo.name))
                            paths.append(path)
                            fresh_paths.append(path)
                            self.pool.between_repos()
                    self.store.update(a, workspaces=paths, pid=0, stamp="",
                                      wake_text=a.wake_text + "\n[runner] Normal repository admission "
                                      "completed. Use only these leased workspaces for code: "
                                      + json.dumps(paths))
            if not (retry.get("retryable") or scope_recovery):
                # A repository added to the lane while this attempt waited reaches it now, not only new
                # attempts. Retry/scope recovery pin the exact workspaces of an unsent prompt: left alone.
                self._admit_lane_repos(a)
        except (WorkspaceError, MeshError, RuntimeError, OSError, subprocess.SubprocessError) as exc:
            self._release_gate(a, "workspace-restore-held")
            self._release_checkout(a)
            if isinstance(exc, BranchInUse):
                self._hold_for_branch(a, exc)
                return
            delay = GATE_HOLD_SECONDS
            if isinstance(exc, InventoryError):
                # A permanent refusal only changes with the config or the journal: back off
                # exponentially per (attempt, config) and say why, instead of a 2 min loop.
                key = (a.id, tuple(sorted(r.name for r in self.lane_repos)))
                n = self._inventory_failures[key] = self._inventory_failures.get(key, 0) + 1
                delay = min(GATE_HOLD_SECONDS * 2 ** (n - 1), TASK_HOLD_SECONDS)
                log.warning("%s: attempt %s refused resume (%s) workspaces=%d config=%s; retry in %ds",
                            self.agent.name, a.id[:8], exc, len(a.workspaces), key[1], delay)
            self._set_resume_hold(a, time.monotonic() + delay, str(exc)[:200])
            raise
        self._clear_hold_log(a.task8)                 # resumed: every hold episode of this task is over
        first_start = a.turns == 0 and not a.session_id
        before_spawn = observed = None
        moved = ""                                # the moved-workspaces block this turn's prompt opens with
        first_text = None
        def first():
            text = (first_text if first_text is not None else
                    self._first_prompt(task, a.mode, a.workspaces, attempt_id=a.id))
            if restored:
                context = [{"previous_session": m["metadata"].get("session_id", ""),
                            "previous_workspaces": m["metadata"].get("workspaces", []),
                            "head": m["fingerprint"]["head"], "wait": m["metadata"].get("wait", {})}
                           for m in restored]
                text += "\n\n[runner] Restored verified WAIT checkpoint into these leased workspaces. " \
                        "Continue the existing work; inspect staged/unstaged/untracked files before edits. " \
                        "Prior session context: " + json.dumps(context) + "\n" + a.wake_text
            return text + self._admission_notice(a)
   # noqa: E731
        try:
            retry = (a.wait or {}).get("interactive_prompt_intent") or {}
            if retry.get("retryable"):
                routed = self._routed_harness
                # The quota proof of the pending prompt: the interactive driver's typed pre-send failure,
                # or a headless print-mode turn the account limit ended before it bound a session.
                quota_handoff = (retry.get("kind") in ("interactive", "headless")
                    and (retry.get("harness") != routed or retry.get("kind") == "headless")
                    and not a.pid and self._quota_admission_required(a)
                    and (routed == self.agent.harness or routed in self.alt_adapters)
                    and (a.harness == retry.get("harness") or (a.harness == routed and not a.session_id))
                    and (delivery_recovery.proven_quota_unsent(
                        interactive.agent_dir(self.cfg.state_dir, self.agent.name), a.id, retry)
                         if retry.get("kind") == "interactive" else self._headless_quota_unbound(a, retry)))
                legacy_handoff = legacy_candidate and self._legacy_handoff_ready(a, routed)
                # A headless start its CLI refused before any conversation reached no model either: the
                # lane's route moved meanwhile (a host start hold lasts), so the prompt goes to the new one.
                start_handoff = (not quota_handoff and not legacy_handoff and retry.get("kind") == "headless"
                    and retry.get("harness") != routed and not a.pid
                    and (routed == self.agent.harness or routed in self.alt_adapters)
                    and (a.harness == retry.get("harness") or (a.harness == routed and not a.session_id))
                    and self._start_refused_unsent(a, retry))
                native_handoff = False
                missing_session = False
                pending_prompt = retry.get("prompt")
                if (retry.get("kind") == "headless" and retry.get("harness") in neurohub.PROVIDERS and not a.pid
                        and isinstance(pending_prompt, str)
                        and hashlib.sha256(pending_prompt.encode("utf-8")).hexdigest() == retry.get("sha256")):
                    native_route = dataclasses.replace(a, harness=retry["harness"])
                    outcome, _ = self._headless_verdict(native_route, retry)
                    missing_session = outcome == NEUROHUB_SESSION_MISSING and bool(retry.get("resume"))
                    native_handoff = (retry["harness"] != routed
                        and outcome in (NEUROHUB_AUTH_UNSENT, NEUROHUB_BACKOFF_UNSENT, NEUROHUB_SESSION_MISSING))
                handoff = quota_handoff or legacy_handoff or start_handoff or native_handoff or missing_session
                if (not same_workspaces(retry.get("workspaces"), a.workspaces)
                        or (retry.get("harness") != a.harness and not handoff)
                        or (retry.get("harness") != routed and not handoff)):
                    self.life.to_unknown(a, expect="ready",
                                         note="unsent prompt scope changed; owner resolution required")
                    self.store.event(a.id, "prompt_retry_scope_changed", "workspaces-or-harness")
                    self.emit("prompt_retry_scope_changed", a, action="owner-resolution")
                    return
                if handoff:
                    # Admission above selected this route. Only exact non-delivery
                    # proof may carry the pending command into a fresh native context.
                    # A quota-unbound Kimi turn starts fresh even when account routing keeps Kimi:
                    # the previous account's requested session is not a bound result of this prompt.
                    # Keep the old intent/journal until _spawn writes the new outbox.
                    if (missing_session or quota_handoff and retry.get("kind") == "headless") and a.harness == routed and a.session_id:
                        if not self.store.update(a, expect="ready", session_id=""):
                            return
                        self.store.event(a.id, "session_restart",
                                         NEUROHUB_SESSION_MISSING if missing_session else HEADLESS_QUOTA_UNBOUND)
                    # _spawn handles a harness change. Either reset's pre-outbox crash state
                    # (routed harness, empty session, old journal) is safe to retry here too.
                    pending_wake = a.wake_text if not a.session_id and not restored else ""
                    def handoff_first():
                        context = first()
                        # A pre-outbox crash already cleared the source session, so
                        # _spawn will not append the pending wake as a new switch.
                        if pending_wake:
                            context += "\n\n" + pending_wake
                        if quota_handoff and retry.get("kind") == "headless":
                            # the previous turn ran it, but stopped on its account limit before it
                            # kept a session: work it did is in the workspaces, not in any session
                            return (context + "\n\n[runner] This exact pending request was not completed: the "
                                    "previous turn stopped on a provider quota limit before it kept a session. "
                                    "Inspect the existing workspaces and preserve completed work:\n" + retry["prompt"])
                        reason = ("because the previous harness reported a quota limit" if quota_handoff
                                  else "because the previous harness refused to start before any conversation"
                                  if start_handoff else "and its previous native writer has stopped")
                        return context + "\n\n[runner] This exact pending request was never sent " + reason + ":\n" + retry["prompt"]
                    def legacy_guard():
                        current = self.store.get(a.id)
                        return (current is not None and self._routed_harness == routed
                                and current.wait.get("interactive_prompt_intent") == retry
                                and self._legacy_handoff_ready(current, routed))
                    started = self._spawn(a, retry["prompt"] if a.session_id else handoff_first(),
                        resume=bool(a.session_id), first_prompt=handoff_first,
                        expect=("ready",), env=env, prompt_is_complete=True,
                        handoff_guard=legacy_guard if legacy_handoff else None)
                else:
                    started = self._spawn(a, retry["prompt"], resume=bool(retry.get("resume")),
                                          expect=("ready",), env=env, prompt_is_complete=True)
            elif scope_recovery:
                previous = scope_recovery["intent"]
                routed = self._routed_harness
                context = first()
                if not restored:
                    manifests = [self.pool._checkpoints().read(Path(row["checkpoint"]))
                                 for row in self.pool._checkpoint_rows(a.id)]
                    history = [{"previous_session": m["metadata"].get("session_id", ""),
                                "previous_workspaces": m["metadata"].get("workspaces", []),
                                "head": m["fingerprint"]["head"],
                                "wait": {k: v for k, v in m["metadata"].get("wait", {}).items()
                                         if k not in ("interactive_prompt_intent", "unsent_scope_recovery")}}
                               for m in manifests]
                    context += "\n\n[runner] Existing verified checkpoint context: " + json.dumps(history)
                if not restored and a.wake_text:
                    context += "\n\n" + a.wake_text
                context += ("\n\n[runner] The following request was never sent. Its original session and "
                            "workspace paths are historical context only. Use only the current leased workspaces "
                            "listed above; preserve the restored work and continue this pending request:\n"
                            + previous["prompt"])
                context += "\nPrevious native session: " + previous["session_id"]
                def scope_guard():
                    current = self.store.get(a.id)
                    return (current is not None and self._routed_harness == routed
                            and current.wait.get("unsent_scope_recovery") == scope_recovery
                            and self._restored_unsent_ready(current))
                started = self._spawn(a, context, resume=False, expect=("ready",), env=env,
                                      prompt_is_complete=True, handoff_guard=scope_guard)
            elif first_start:
                declared = (a.wait or {}).get("runner_declared") and a.wake_text
                if declared and a.mode == "review":
                    # a merge wait the runner declared on SHIP woke: the author's first session starts on it
                    self._review_why[a.task_id] = {"event": prompts.wake_event(a.wake_text) or a.wake_text[:600],
                                                   "since": str(a.wait.get("since") or "")}
                first_text, before_spawn, observed = self._prepare_first_start(a, task)
                keep = ""
                if declared and a.mode == "work":
                    # the card came back to the author after SHIP: the author's own earlier session goes on
                    # when it can (as an ordinary work start would), told the gate's answer
                    keep = self._ownership_return_verdict(a, task)[0]
                    if keep:
                        self.store.update(a, session_id=keep, harness=self._routed_harness)
                        a = self.store.get(a.id) or a
                    first_text += ("\n\n[runner] The reviewer's SHIP reached you with the card handed back; the "
                                   "runner declared your merge wait on that head and the merge gate ran without "
                                   "you. Its answer:\n" + a.wake_text)
                started = self._spawn(a, first(), resume=bool(keep), expect=("ready",), env=env,
                                      **({"first_prompt": first} if keep else {}),
                                      **({"before_spawn": before_spawn} if before_spawn else {}))
            elif not a.session_id:
                started = self._spawn(a, first(), resume=False, expect=("ready",), env=env,
                                      **({"before_spawn": before_spawn} if before_spawn else {}))
            else:
                moved = self._moved_notice(a)
                text = (moved + (a.wake_text or prompts.wake_prompt(task, "resumed")) + self._news_since_last_turn(a)
                        + (self._evidence_edges(a.task_id, a.task8) if a.mode == "work" else "")
                        + self._admission_notice(a))
                started = self._spawn(a, text, resume=True, expect=("ready",), first_prompt=first, env=env)
            if not started and fresh_paths:
                current = self.store.get(a.id)
                if (current and current.state == "ready" and current.pid == 0
                        and current.note.startswith("launch readiness ")):
                    # Only leases allocated by this recovery attempt may be returned.
                    # release() still holds dirty/non-repository-clean slots for inspection.
                    self.pool.release(a.id, paths=fresh_paths)
                    self.store.update(current, workspaces=prior_workspaces)
                    self.store.event(a.id, "resume_readiness_fresh_slots_reconciled",
                                     json.dumps({"count": len(fresh_paths)}))
            if started:
                if first_start:
                    self._first_start_succeeded(a, task, observed)
                # A passing start gate alone does not end the hold: fresh human,
                # auth and workspace admission can still refuse the same attempt.
                self.store.mark(a.agent, a.task_id, "workspace_ready_hold", "")
                self.store.mark(a.agent, a.task_id, self.ADMISSION_NOTICE, "")
                if moved:                          # told once: later turns already have it in history
                    self.store.mark(a.agent, a.task_id, self.MOVED_NOTICE, "")
        except BaseException:
            cur = self.store.get(a.id)
            if not (cur and cur.pid):              # the turn did not start: nothing will settle it
                self._release_gate(a, "not-started")
            raise

    def _restore_session_verdict(self, a: Attempt, paths: list[str], restored: list[dict]) -> tuple[bool, str]:
        """(keep the native session, reason) after a checkpoint restore of this attempt.

        Kept when every restored workspace is at the very path the session ran in, the
        checkpoint recorded this attempt's own session/harness/cwd, and nothing changed since.
        A restore into other slots also keeps a Claude session when its launch carries the path
        guard (``_moved_restore_guarded``); otherwise the moved session starts fresh.
        """
        if not a.session_id:
            return False, "session_missing"
        meta = [m.get("metadata", {}) for m in restored]
        if not meta or any(m.get("session_id") != a.session_id for m in meta):
            return False, "session_unverified"
        if any(m.get("harness") != a.harness or m.get("cwd") != str(self.agent.profile_dir) for m in meta):
            return False, "cwd_or_harness_changed"
        if sorted(paths) != sorted(a.workspaces) or any(sorted(m.get("workspaces", [])) != sorted(paths) for m in meta):
            if self._moved_restore_guarded(a, paths, meta):
                return True, "workspace_restore_moved"
            return False, "path_changed"
        return True, "workspace_restore_same_path"

    # {"session_id", "attempt", "moves": {stale path: current path}}: what the path guard of this native
    # session refuses. Keyed by session, not attempt: an ownership return resumes the same session.
    WORKSPACE_MOVES = "workspace_moves"
    # the same shape: the moves the next resumed turn of this attempt has not been told about yet
    MOVED_NOTICE = "workspace_moved_notice"

    def _moved_restore_guarded(self, a: Attempt, paths: list[str], meta: list[dict]) -> bool:
        """The restore put this session's own working copies into other slots, and the session can be kept.

        The old paths are all over the session's history and may now hold another attempt's work; the
        agents skip permission prompts. So the session is kept only when its launch installs the path
        guard that refuses those paths (an interactive Claude session), and the checkpoint proves which
        path moved where. Everything else starts fresh, as before."""
        if any(sorted(m.get("workspaces", [])) != sorted(a.workspaces) for m in meta):
            return False                 # the checkpoint did not record the paths this session ran in
        return bool(self._restore_moves(a, paths)) and self._path_guard_ready(a)

    def _path_guard_ready(self, a: Attempt) -> bool:
        """This attempt's next launch can carry the PreToolUse path guard: a Claude session started by the
        interactive driver, whose per-session settings take hooks (tui_driver.harness_argv). Headless
        ``claude -p`` and Codex get no such hook from the runner."""
        adapter = self.adapter_for(a.harness)
        return (a.harness == "claude" and getattr(adapter, "name", "") == "claude"
                and isinstance(adapter, interactive.InteractiveAdapter) and interactive.GUARD.is_file())

    def _restore_moves(self, a: Attempt, paths: list[str]) -> dict[str, str]:
        """{old: new} of the slots this restore changed, from the checkpoint journal; {} when the journal
        does not account for exactly the attempt's old paths and the restored ones."""
        rows = self.pool._checkpoint_rows(a.id)
        if (sorted(r["source"] for r in rows) != sorted(a.workspaces)
                or sorted(r["target"] or "" for r in rows) != sorted(paths)):
            return {}
        return {r["source"]: r["target"] for r in rows if r["source"] != r["target"]}

    def _session_moves(self, a: Attempt, key: str) -> dict[str, str] | None:
        """The moves a ``WORKSPACE_MOVES``/``MOVED_NOTICE`` mark holds for this attempt's native session:
        {} when none, None when the mark cannot be read (the caller fails closed)."""
        raw = self.store.mark(a.agent, a.task_id, key)
        if not raw or not raw[0]:
            return {}
        try:
            data = json.loads(raw[0])
        except ValueError:
            return None
        if not isinstance(data, dict) or not isinstance(data.get("moves"), dict):
            return None
        if not a.session_id or data.get("session_id") != a.session_id:
            return {}                    # another session's moves: this one never saw those paths
        if key == self.MOVED_NOTICE and data.get("attempt") != a.id:
            return {}
        return data["moves"]

    def _moved_marks(self, a: Attempt, paths: list[str]) -> tuple[dict[str, str], int]:
        """The marks that record a guarded moved restore, and how many slots moved. Each move is recorded
        under the old path and its physical path (the session may have been told either), leading to the
        path the session is told now; earlier moves of the same session follow it (``path_guard.chain``)."""
        moves = self._restore_moves(a, paths)
        told = dict(zip(paths, self._issued_paths(a.id, paths)))
        fresh = {stale: told[new] for old, new in moves.items()
                 for stale in dict.fromkeys((old, os.path.realpath(old)))}
        current = set(paths) | set(told.values())
        marks = {}
        for key in (self.WORKSPACE_MOVES, self.MOVED_NOTICE):
            chained = path_guard.chain(self._session_moves(a, key) or {}, fresh, current)
            marks[key] = json.dumps({"session_id": a.session_id, "attempt": a.id, "moves": chained})
        return marks, len(moves)

    def _moved_notice(self, a: Attempt) -> str:
        """The block that opens the first resumed turn after a move ("" when there is nothing to tell)."""
        return prompts.moved_workspaces_block(self._session_moves(a, self.MOVED_NOTICE) or {})

    def _path_guard_launch(self, a: Attempt) -> str | None:
        """Prepare the path guard for resuming ``a``'s session: "" when the session has no moved working
        copies, the map file the driver installs the guard from, or None when the session has moves but
        this launch cannot carry the guard (then it must not resume)."""
        moves = self._session_moves(a, self.WORKSPACE_MOVES)
        if moves == {}:
            return ""
        if moves is None or not self._path_guard_ready(a):
            return None
        path = path_guard.moves_path(interactive.agent_dir(self.cfg.state_dir, self.agent.name), a.id)
        try:
            path_guard.write(path, moves)
        except OSError as exc:
            log.warning("%s: #%s path guard map not written: %s", self.agent.name, a.task8, exc)
            return None
        return str(path)

    def _news_since_last_turn(self, a: Attempt) -> str:
        since = parse_time(a.turn_started_at)
        if since is None:
            return ""
        try:
            return prompts.new_comments_block(foreign_comments(self.mesh.comments(a.task_id), self.agent_id, since))
        except MeshError:
            return ""

    def _evidence_edges(self, task_id: str, task8: str) -> str:
        """The open evidence edges waiting on this card, read at turn start; '' when there are
        none. An unreadable or malformed edge set drops the block with one runner.log line, never the turn."""
        try:
            return prompts.evidence_edges_block(task_id, self.mesh.dependencies(task_id),
                                                closed=lambda status_id: known_category(status_id) in CLOSED)
        except Exception as exc:                            # noqa: BLE001 - a hint must not break the turn
            log.warning("%s: #%s evidence edges unreadable, block omitted: %s", self.agent.name, task8,
                        str(exc)[:200])
            return ""

    def _new_comment_since(self, task_id: str, at: dt.datetime) -> bool:
        try:
            return foreign_comment(self.mesh.comments(task_id), self.agent_id, at) is not None
        except MeshError:
            return False

    def _correction_rearmed(self, task_id: str, failed_at: dt.datetime) -> bool:
        """Someone else's comment, or this agent's own ``continue_next`` with a note recorded in Mesh
        after the hold, repairs a same-identity coordinator hold; routine notes and text lines cannot."""
        try:
            comments = self.mesh.comments(task_id)
        except MeshError:
            return False
        if foreign_comment(comments, self.agent_id, failed_at):
            return True
        try:
            rows = self.mesh.turn_outcomes(task_id)
        except (MeshError, OSError):
            return False
        for row in rows:                                 # newest first
            at = parse_time(row.get("created_at"))
            if at is None or at <= failed_at:
                return False
            if row.get("agent_id") == self.agent_id:
                return row.get("kind") == "next" and bool(" ".join(str(row.get("note") or "").split()))
        return False

    def _failed_recently(self, task_id: str, failed_at: dt.datetime) -> bool:
        """A failed task is not retried until someone else writes on it or the
        cooldown passes: retrying at once only repeats the same failure."""
        if now() - failed_at >= dt.timedelta(hours=self.cfg.failed_cooldown_hours):
            return False
        try:
            return foreign_comment(self.mesh.comments(task_id), self.agent_id, failed_at) is None
        except MeshError:
            return True

    def _issued_paths(self, attempt_id: str, paths: list[str]) -> list[str]:
        """Paths as the session must see them. A refusal keeps the recorded path in the text only:
        _spawn refuses the same slot before any process starts."""
        try:
            return [self.pool.issue(attempt_id, p) for p in paths]
        except WorkspaceError:
            return list(paths)

    def _pool_alias_notice(self, a: Attempt, issued: list[str], prefix: str) -> str:
        inventory = {spec.name: spec for spec in self.lane_repos}
        projects = {spec.project for spec in inventory.values() if spec.pool_alias_of}
        if not projects:
            return ''
        paths = dict(zip(a.workspaces, issued))
        receipt = []
        for row in self.pool.rows():
            spec = inventory.get(row['pool'].split('/', 1)[1])
            if (row['attempt'] != a.id or row['state'] != 'leased' or row['path'] not in paths
                    or spec is None or spec.project not in projects):
                continue
            path = Path(paths[row['path']])
            receipt.append({'pool': spec.name, 'pool_alias_of': spec.pool_alias_of,
                            'project': spec.project._asdict(), 'workspace': str(path),
                            'head': git(path, 'rev-parse', 'HEAD', env=self.pool.env),
                            'branch': git(path, 'rev-parse', '--symbolic-full-name', 'HEAD', env=self.pool.env)})
        if not receipt:
            return ''
        return '\n' + prefix + json.dumps({
            'workspaces': receipt, 'instruction': 'These are separate workspaces of the same admitted project. '
            'Preserve each HEAD and WIP separately.'}, sort_keys=True) + '\n'

    def _first_prompt(self, task: dict, mode: str, paths: list[str], changed: dict | None = None,
                      attempt_id: str = "") -> str:
        if attempt_id:
            paths = self._issued_paths(attempt_id, paths)
        if not str(task.get("description") or "").strip():
            # K5: the prompt carries the description; a listing row may hold it empty, so read the card once
            try:
                full = self._task(task["id"]) or {}
            except MeshError:
                full = {}
            task = {**task, **{k: full[k] for k in ("description", "open_dependency_count") if k in full}}
        comments = self._comments(task["id"])
        if mode == "review":
            protocol = prompts.load_preamble(self.agent.review_prompt_file) if self.agent.review_prompt_file else ""
            changed = changed or {}
            news, fresh = "", []
            since = parse_time(changed.get("since"))
            if since:
                fresh = foreign_comments(comments, self.agent_id, since)
                news = prompts.new_comments_block(fresh)
            return prompts.review_prompt(task, self.agent.name, paths, comments, self.preamble, protocol,
                                         changed=changed.get("event", ""), news=news, news_comments=fresh,
                                         unreviewed_hours=changed.get("unreviewed_hours"),
                                         harness=self._routed_harness)
        stopped = self._where_you_stopped(task, paths, comments, attempt_id) if attempt_id else ""
        return prompts.start_prompt(task, self.agent.name, paths, comments, self.preamble,
                                    merge=self.merge_enabled, harness=self._routed_harness, stopped=stopped,
                                    evidence=self._evidence_edges(task["id"], task["id"][:8]))

    # Why a fresh session started on a card this lane worked on, in the words the agent reads. Keys are the
    # restart reasons the launch records (``_record_launch``: restore_session, ownership_return,
    # harness_switch, session_missing, session_restart).
    FRESH_START_REASONS = {
        "harness_switch": "this lane now runs on another harness ({detail}) and a session cannot move between "
                          "harnesses",
        "session_missing": "your previous session could not be found under the account this lane runs on now",
        "session_unverified": "the restored checkpoint could not prove that it belongs to your previous session",
        "resume_unsupported": "the harness refused to resume your previous session",
        "path_changed": "your working copies moved to other paths and this launch cannot guard the old ones",
        "cwd_or_harness_changed": "this lane's harness or profile directory changed since your previous session",
        "ownership_return": "the card was closed (done or cancelled) and reopened since your previous session",
        "turn_cap": "your previous attempt stopped at the turn cap ({detail})",
        "context_rotation": "one call of your previous session carried more context than this lane's limit, so "
                            "the runner rotated it; the card, its comments and your working copies hold the "
                            "state",
        "gave_up": "the runner gave up on your previous session ({detail}) and nobody above you can take the "
                   "card, so it started again in this fresh session; end every turn with exactly one Mesh "
                   "turn command",
    }

    def _where_you_stopped(self, task: dict, paths: list[str], comments: list[dict], attempt_id: str) -> str:
        """The "where you stopped" block of a fresh session's first prompt on a card this lane already worked
        on: this attempt ran turns and lost its session, or an earlier attempt of this lane on the card ran
        at least one turn. '' for a card the lane never worked on, for review turns, and when the earlier
        session is about to be kept (an ownership return resumes it)."""
        a = self.store.get(attempt_id)
        if a is None or a.mode != "work":
            return ""
        prev = None if a.turns else self.store.previous_work(self.agent.name, a.task_id, a.id)
        if not a.turns and prev is None:
            return ""
        reason = self._fresh_start_reason(a, task, prev)
        if reason is None:
            return ""
        mine = [c for c in comments if (c.get("author_id") or (c.get("author") or {}).get("id")) == self.agent_id
                and not (c.get("body") or "").startswith("[runner")]
        closing = mine[-1] if mine else None
        line = ((prev or a).wait or {}).get("line") or ""
        return prompts.where_you_stopped_block(reason, closing, line, self._linked_merge_requests(task),
                                               [(p, self._git_status(p)) for p in paths])

    def _fresh_start_reason(self, a: Attempt, task: dict, prev: Attempt | None) -> str | None:
        """Why this session is new, in plain words; None when the earlier session will be kept."""
        words = self.FRESH_START_REASONS
        if a.turns:
            code, detail = "session_missing", ""
            for _, kind, raw in self.store.events(a.id):       # the latest recorded cause wins
                if kind == "restore_session":
                    try:
                        info = json.loads(raw)
                    except ValueError:
                        continue
                    if info.get("intent") == "start":
                        code = info.get("reason") or code
                elif kind == "harness_switch":
                    code, detail = kind, raw
                elif kind == "session_missing":
                    code = kind
                elif kind == "session_restart":
                    code = raw or "session_missing"
            return words.get(code, "your previous session ended ({code})").format(detail=detail, code=code)
        keep, why, _ = self._ownership_return_verdict(a, task)
        if keep:
            return None
        if why in words:
            return words[why].format(detail="")
        note = (prev.note if prev else "") or ""
        if note.startswith(GAVE_UP_REFED_NOTE):
            return words["gave_up"].format(detail=note[len(GAVE_UP_REFED_NOTE) + 2:][:200])
        if cap := re.search(r"stopped after (\d+) turns", note):
            return words["turn_cap"].format(detail=f"{cap[1]} turns")
        if note.startswith(LEFT_WHILE_IDLE) or note.startswith("task left the agent"):
            return "the card left this lane and came back since your previous attempt ended"
        return ("your previous attempt on this card ended" + (f" ({note[:200]})" if note else "")
                + " and a new attempt started")

    def _linked_merge_requests(self, task: dict) -> list[str]:
        """The card's merge request links, when the task data has them (``vcs_links``) or says it has some
        (``vcs_link_count``); an unreadable list is left out."""
        links = task.get("vcs_links")
        if not isinstance(links, list):
            if not task.get("vcs_link_count"):
                return []
            try:
                links = self.mesh.vcs_links(task["id"])
            except (MeshError, OSError):
                return []
        out = []
        for link in links:
            if not isinstance(link, dict) or link.get("link_type") not in ("pr", "mr", "merge_request"):
                continue
            state = ", ".join(str(v) for v in (link.get("status"), link.get("pipeline_status")
                                                and f"pipeline {link['pipeline_status']}") if v)
            out.append(f"{link.get('url') or link.get('title') or link.get('external_id')}"
                       + (f" ({state})" if state else ""))
        return out[:10]

    @staticmethod
    def _git_status(path: str) -> list[str] | None:
        """``git status --short`` of a working copy: its lines, or None when it cannot be read."""
        try:
            done = subprocess.run(["git", "-C", path, "status", "--short"], capture_output=True, text=True,
                                  timeout=15)
        except (OSError, subprocess.SubprocessError):
            return None
        if done.returncode != 0:
            return None
        return [line for line in done.stdout.splitlines() if line.strip()]

    def _own_hold_hours(self) -> float:
        own = self.agent.review_own_hold_hours
        return self.cfg.review_own_hold_hours if own is None else own

    def _verdict_re(self, own: bool = False) -> re.Pattern | None:
        key = "review_own_verdict_pattern" if own else "review_verdict_pattern"
        raw = getattr(self.agent, key)
        raw = getattr(self.cfg, key) if raw is None else raw
        return re.compile(raw, re.I | re.M) if raw else None

    def _verdict_event(self, comments: list[dict], since: dt.datetime, heads, hit: list | None = None) -> str:
        """The newest review verdict written at or after ``since`` by anyone (the author
        may run the reviewer itself and post the verdict as its own comment, then it is
        the anchor of ``since``): after SHIP the author merges, after DO-NOT-SHIP it fixes.
        A verdict naming a commit counts only on the head of a linked merge request when
        those heads are known (``heads()``: shas, empty = no linked MR, None = cannot tell now).
        ``hit``, when given, receives the comment that carries the verdict."""
        theirs, mine = self._verdict_re(), self._verdict_re(own=True)
        for c in reversed(comments):
            at = parse_time(c.get("created_at"))
            if at is None or at < since:
                break
            body = c.get("body") or ""
            if body.startswith("[runner"):
                continue
            author = c.get("author_id") or (c.get("author") or {}).get("id")
            pattern = mine if author == self.agent_id else theirs
            if pattern is None:
                continue
            found = [m for m in pattern.finditer(body) if not ENUMERATED_VERDICTS.search(verdict_line(body, m)[0])]
            if not found:
                continue
            m = found[-1]
            groups = m.groupdict()
            sha = (groups.get("sha") or "").lower()
            if sha:
                known = heads()
                if known is None:
                    continue                    # cannot tell the head now: next pass
                if known and not any(h.startswith(sha) or sha.startswith(h) for h in known):
                    continue                    # a verdict on an older commit
            who = c.get("author_name") or (c.get("author") or {}).get("name") or "someone"
            line = verdict_line(body, m)[1].strip() or m.group(0).strip()
            if hit is not None:
                hit.append(c)
            return f"review verdict {groups.get('verdict') or m.group(0)} by {who}: {line[:200]}"
        return ""

    def _own_work(self, task_id: str, comments: list[dict]) -> tuple[Attempt, dt.datetime, dict | None] | None:
        """The agent's newest work attempt on this task that did work of its own:
        (attempt, end of its last turn, the agent's last comment in it). A task that
        left the agent while it was parked, or an attempt that never ran a turn, is
        not the agent's work. The end is the agent's own last comment in the attempt
        (Mesh clock, the same clock as everyone else's comments); without one, the
        end of its last turn — never when the runner noticed the attempt closed."""
        best = None
        for a in self.store.by_state(self.agent.name, ("completed",)):
            if a.task_id != task_id or a.mode != "work" or not a.turns or a.note.startswith(LEFT_WHILE_IDLE):
                continue
            closed = parse_time(a.updated_at)
            if closed is None:
                continue
            end = min(t for t in (closed, parse_time(a.leader_done_at)) if t)
            begun = parse_time(a.created_at) or end
            last = None
            for c in comments:
                at = parse_time(c.get("created_at"))
                author = c.get("author_id") or (c.get("author") or {}).get("id")
                if (author == self.agent_id and at and begun - CLOCK_SLACK <= at <= closed + CLOCK_SLACK
                        and not (c.get("body") or "").startswith("[runner")):   # the runner writes as the agent
                    last = c
            if last is not None:
                end = parse_time(last["created_at"])
            if best is None or end > best[1]:
                best = (a, end, last)
        return best

    @staticmethod
    def _heads(targets: list[tuple[str, str]], gl: "_GitLabReads | None") -> list[str] | None:
        """Heads of the linked merge requests; empty = none known; None = GitLab is down
        right now (a verdict on a commit waits for it)."""
        out = []
        for kind, target in targets if gl else []:
            try:
                sha = str(gl.get_mr(target).get("sha") or "").lower()
            except _GitLabDown:
                return None
            except _TargetUnreadable:
                continue
            if sha:
                out.append(sha[:40])
        return out

    def _task_heads(self, task_id: str) -> list[str] | None:
        """Heads of the task's linked GitLab merge requests (``_heads``); None = cannot tell now."""
        try:
            links = self.mesh.vcs_links(task_id)
        except MeshError:
            return None
        gl = _GitLabReads(self) if self.gitlab else None
        return self._heads([("mr", t) for t in gitlab_mr_targets(links, self.gitlab.base_url)] if gl else [], gl)

    def _ship_since(self, task: dict, comments: list[dict], since: dt.datetime) -> bool:
        """A SHIP verdict on the current head was posted after ``since``."""
        return self._verdict_event(comments, since, lambda: self._task_heads(task["id"])).startswith(
            "review verdict SHIP ")

    def _stale_ci_baseline(self, a, wait: dict) -> str:
        """Text for a typed CI wait whose baseline differs from the current result that the agent was
        already told about: the delivery is durably suppressed, so that wait would sleep for good.
        '' = fine (baseline is current, the result is new to the agent, the predicate would not
        wake on it anyway, or it cannot be read/validated: the normal evaluator owns those)."""
        contract = wait["ci_change"]
        if contract.get("jobs") or contract.get("attempt"):
            return ""                           # read from its jobs: _jobs_wait_problem owns this
        try:
            sha, pid, status = ci_observation(self.gitlab, wait["kind"], wait["target"])
            if (sha, pid, status) == (contract["sha"], contract["pipeline"], contract["status"]):
                return ""
            if status not in ("success", "failed", "canceled", "cancelled", "skipped", "manual"):
                return ""
            if contract.get("predicate") == "success" and status != "success":
                # until=success never wakes on a non-success result; the normal evaluator
                # owns that case (owner notice), so do not bounce it here
                return ""
            if self._ci_delivered(a.task_id, ci_delivery_key(wait["target"], pid)) != f"{sha}:{pid}:{status}":
                return ""
            state = ("blocked on manual jobs (they start only by your action)" if status == "manual"
                     else f"finished: {status}")
            return (f"{wait['kind']} {wait['target']} already {state} (pipeline {pid}, {str(sha)[:8]}) "
                    f"and you were told. Your baseline after={contract['sha']}:{contract['pipeline']}:"
                    f"{contract['status']} is stale, so this wait would never wake. Act on the result "
                    f"(fix, retry, merge, ROUTE), or wait for a NEW observation with "
                    f"after={sha}:{pid}:{status}")
        except Exception as exc:
            log.warning("%s: #%s stale CI baseline check failed, baseline retained: %r",
                        self.agent.name, a.task8, exc)
            return ""

    def _jobs_wait_problem(self, a: Attempt, outcome: Outcome) -> str:
        """Send-back text for a typed wait on named jobs (``jobs=[...]``) that cannot wake: a name
        the pipeline has no job for, a target with no job reads (a GitHub run), or jobs whose final
        result was already delivered to the agent. '' = accept (also: not a jobs wait, or the
        target is unreadable right now — the wait stands). On someone else's MR (``_foreign_mr_card``)
        only a red result under until=change is sent back, with its owner named and no fix asked for:
        the owner makes the next head, and the evaluator wakes any other such wait on it."""
        ci = outcome.extra.get("ci_change") or {}
        jobs = ci.get("jobs")
        if outcome.kind not in ("pipeline", "mr") or not jobs or ci.get("attempt") or self.gitlab is None:
            return ""
        target, names = outcome.target, ",".join(jobs)
        try:
            sha, pid, pipeline_status = ci_observation(self.gitlab, outcome.kind, target)
            status, identity = target_jobs_state(self.gitlab, target, pid, jobs, pipeline_status)
        except UnknownJobs as e:
            return (f"{outcome.kind} {target}: {e} (pipeline {pid}, {sha[:8]}), so this wait cannot complete "
                    "and was sent back. Copy the job names from the pipeline, or wait on the pipeline itself.")
        except ValueError as e:
            if getattr(self.gitlab, "github_owns", lambda _t: False)(target):
                return (f"{outcome.kind} {target}: jobs=[...] waits read GitLab pipeline jobs; a GitHub run has "
                        "none. Wait on the run itself, without jobs=.")
            log.info("%s: #%s jobs wait check failed, wait kept: %r", self.agent.name, a.task8, e)
            return ""
        except Exception as e:                  # noqa: BLE001 - unreadable: the wait stands
            log.info("%s: #%s jobs wait check failed, wait kept: %r", self.agent.name, a.task8, e)
            return ""
        if status == "running":
            return ""
        delivered = lambda key: self._ci_delivered(a.task_id, key)  # noqa: E731
        if ci.get("predicate") == "success" and status != "success":
            told = owner_action_delivered(target, sha, pid, f"jobs[{names}]:{status}", delivered, identity)
        else:
            told = delivered(ci_delivery_key(target, pid, jobs)) == f"{sha}:{pid}:{identity}:{status}"
        if not told:
            return ""                           # new to the agent: the evaluator wakes on it
        state = ("are held by a manual job (it starts only by hand)" if status == "manual"
                 else f"already finished: {status}")
        if outcome.kind == "mr":
            try:
                card = self._foreign_mr_card(a, None, target)
            except Exception as e:              # noqa: BLE001 - unreadable: the wait stands
                log.info("%s: #%s jobs wait owner check failed, wait kept: %r", self.agent.name, a.task8, e)
                return ""
            if card is not None:
                # someone else's MR, as for the aggregate status (``_dead_wait_text``): a red result
                # under until=change is sent back naming its owner; anything else stands
                if ci.get("predicate") == "change" and status in ("failed", "canceled", "skipped"):
                    return self._foreign_change_text(f"{outcome.kind} {target}: job(s) {names} {state} "
                                                     f"(pipeline {pid}, {sha[:8]})", card, target)
                return ""
        return (f"{outcome.kind} {target}: job(s) {names} {state} (pipeline {pid}, "
                f"{sha[:8]}) and you were told, so this wait would never wake. Act on the result (fix, "
                "retry the job, merge, ROUTE), then wait on the new state.")

    def _missing_pipeline_wait(self, a: Attempt, outcome: Outcome) -> str:
        """Send-back text for a ``pipeline`` wait whose target its host answers 404 for: it can
        never be observed, so parking it would only wait for the error limit. Any other failure
        (timeout, 5xx, unreadable answer) is transient: '' and the wait stands."""
        if outcome.kind != "pipeline" or self.gitlab is None:
            return ""
        target = outcome.target
        try:
            self.gitlab.get_pipeline(target)
        except urllib.error.HTTPError as exc:
            if exc.code != 404:
                log.info("%s: #%s pipeline wait check failed, wait kept: %r", self.agent.name, a.task8, exc)
                return ""
            return (f"pipeline {target} not found on {pipeline_host(self.gitlab, target)}; give a GitLab "
                    "pipeline id or a GitHub Actions run of a GitHub-hosted repo. This wait cannot complete "
                    "on its own and was sent back.")
        except Exception as exc:                # noqa: BLE001 - unreadable: the wait stands
            log.info("%s: #%s pipeline wait check failed, wait kept: %r", self.agent.name, a.task8, exc)
        return ""

    def _canceled_pipeline_wait(self, a: Attempt, outcome: Outcome) -> tuple[str, bool]:
        """(bounce text, dead_again) for a typed ``pipeline`` wait (until=change or until=success)
        on a pipeline in a terminal canceled/skipped state with no queued or running job: no retry
        is coming, so nothing will change it. The agent is told once per (target, status), with
        the newer pipeline of the same ref when there is one. The same dead wait declared again
        after that is kept as an ordinary wait (``dead_again``: the other sent-back checks must not
        bounce it either) and leaves a ``dead_pipeline_rewait`` mark for the hourly report.
        ('', False) = not this case, or unreadable: the wait stands."""
        ci = outcome.extra.get("ci_change")
        if outcome.kind != "pipeline" or not ci or ci.get("jobs") or ci.get("attempt") or self.gitlab is None:
            return "", False
        target = outcome.target
        try:
            row = self.gitlab.get_pipeline(target)
            sha, pid, status = ci_observation(self.gitlab, "pipeline", target, row=row)
            if status not in ("canceled", "cancelled", "skipped") or self.gitlab.pipeline_has_active_jobs(target):
                return "", False
            key = f"{target}:{status}"
            # one durable mark per (task, target, status), never truncated; claim() is atomic
            if not self.store.claim(self.agent.name, a.task_id, f"canceled_bounce:{key}", "1"):
                self.store.mark(self.agent.name, a.task_id, "dead_pipeline_rewait", key)
                log.info("%s: #%s declared the dead wait on %s again after a bounce; kept as a wait",
                         self.agent.name, a.task8, target)
                return "", True
        except Exception as exc:                # noqa: BLE001 - unreadable: the wait stands
            log.warning("%s: #%s canceled pipeline wait check failed, wait kept: %r", self.agent.name,
                        a.task8, exc)
            return "", False
        project = target.rsplit("#", 1)[0]
        text = (f"pipeline {pid} is {status}; nothing will change it (terminal state at {sha[:8]}, no queued or "
                "running job). Retry it, push, or wait on a newer pipeline")
        try:
            newer = self.gitlab.newer_pipeline(target, row)
        except Exception as exc:                # noqa: BLE001 - the hint is optional
            log.info("%s: #%s newer pipeline lookup failed: %r", self.agent.name, a.task8, exc)
            newer = None
        nsha, nid = (str((newer or {}).get("sha") or ""), (newer or {}).get("id"))
        if newer and re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", nsha) and type(nid) is int:
            text = (f"pipeline {pid} is {status}; nothing will change it. Retry it, push, or wait on the newer "
                    f"pipeline {nid} ({str(newer.get('status') or 'unknown')}, {nsha[:8]}) for the same ref: "
                    f"`wait_for on=pipeline project_path={project} pipeline_id={nid} until=changed after_sha={nsha} "
                    f"after_pipeline_id={nid} after_status={newer.get('status')}`")
        elif newer and type(nid) is int:
            text = (f"pipeline {pid} is {status}; nothing will change it. Retry it, push, or wait on the newer "
                    f"pipeline {nid} ({str(newer.get('status') or 'unknown')}) for the same ref")
        else:
            text += " (none exists yet for this ref)."
        return text, False

    def _unattended_ci_wait(self, a: Attempt, outcome: Outcome) -> str:
        """Declaration check of a typed CI/MR wait: see ``_dead_wait_text``."""
        if outcome.kind not in ("pipeline", "mr") or self.gitlab is None:
            return ""
        try:
            return self._dead_wait_text(a, outcome.kind, outcome.target, outcome.extra.get("ci_change"),
                                        outcome.extra.get("mr_state"))
        except Exception as exc:                # noqa: BLE001 - unreadable: the wait stands
            log.warning("%s: #%s %s wait check failed, wait kept: %r", self.agent.name, a.task8,
                        outcome.kind, exc)
            return ""

    def _dead_wait_text(self, a: Attempt, kind: str, target: str, ci, merged, parked: bool = False) -> str:
        """Text for a typed CI/MR wait whose condition nobody will bring about:
        - ``pipeline ... until=success`` on a pipeline already ``manual`` (its next stage
          starts only by hand, usually after a review), ``failed`` or ``canceled``;
        - a plain ``pipeline`` wait (no until/after) on a pipeline still ``manual`` at the same
          commit after that manual state was already delivered to the agent (see
          ``_manual_state_delivered``): it would only wake on the same news again;
        - ``pipeline ... until=change`` on a pipeline that has finished (any final state,
          ``manual`` included) at the declared baseline: only the agent's own action moves it;
        - ``mr ... until=merged`` or ``until=change`` on the task's own open MR whose head
          pipeline is ``success`` or ``manual`` and which carries no review label
          (``review_label_prefix``): nobody will merge it, nothing will change it. Behind a merge
          gate an ``until=merged`` wait is accepted without the label when the MR's card carries a
          SHIP verdict on its head (``_ship_on_head``): the gate reads that verdict;
        - ``mr ... until=change`` on an MR whose head pipeline is ``failed``/``canceled`` (any MR),
          or ``manual`` (the task's own MR, review label or not): a new head or a retry is the
          agent's or the owner's action, not an event that will arrive by itself. On someone else's
          MR the text names its owner and never asks for a push (``_foreign_change_text``);
        - ``mr ... until=merged`` on the task's own open MR that conflicts with its target or is
          behind it (``mr_merge_blocker``), or whose head pipeline is ``failed``/``canceled``/``skipped``
          after that red result was already delivered to the agent (``_red_head_delivered``): it
          will not merge as is. A red head not yet delivered is accepted once, so that the
          evaluator's owner notice reaches the agent. Behind a merge gate an MR that is only
          behind is no blocker: the gate syncs it right before merging.
        - ``mr ... until=success`` on the task's own open MR whose head pipeline is
          ``failed``/``canceled``/``skipped`` after that red result was already delivered to the
          agent: no new head pipeline comes by itself. Not yet delivered: accepted once, as above.
          On someone else's MR (``_foreign_mr_card``) these two rules accept: its owner makes the
          new head, and the evaluator tells the waiter once whose MR it is (``foreign_mr_notice``).
        The MR is the task's own when it is linked to the task, names the task id in its title,
        description or source branch, or was authored by this agent's GitLab user and is linked to
        no other card (``_owns_mr``). A result that
        differs from the declared baseline and is new to the agent is left to wake the wait on the
        next tick.
        '' = accept: anything else, an until=change whose new observation will wake the wait
        anyway, or an MR not owned by this task. A target that cannot be read raises.

        ``parked``: the MR ``until=merged`` and ``until=success`` rules applied to a wait that already
        stands (declared before a rule existed), once per wait, after its evaluator found nothing new.
        Left out: pipeline waits (a pipeline is retried in place, by anyone), ``until=change`` (its
        evaluator wakes on any new result, whoever makes it), the no-review-label rule and every rule
        on a ``manual`` head (a reviewer may still label the MR or start its jobs)."""
        if kind not in ("pipeline", "mr") or self.gitlab is None:
            return ""
        if ci and (ci.get("jobs") or ci.get("attempt")):
            return ""                           # read from its jobs, not the aggregate: _jobs_wait_problem
        if kind == "pipeline" and (parked or not ci):
            # parked: a failed pipeline can still be retried in place by anyone; its evaluator wakes then
            return "" if parked else self._delivered_manual_plain_wait(a, target)
        if kind == "pipeline":
            row = self.gitlab.get_pipeline(target)
            sha, pid, status = ci_observation(self.gitlab, "pipeline", target, row=row)
            if ci.get("predicate") != "success":
                if status not in ("success", "failed", "canceled", "cancelled", "skipped", "manual"):
                    return ""
                if self._result_new_to_agent(a, target, ci, sha, pid, status):
                    return ""                   # the evaluator wakes on it
                return self._dead_change_text("pipeline", target, sha, pid, status)
            if status == "manual":
                # its manual jobs start only after a review (by the merge gate, when there is one)
                return manual_pipeline_text(target, sha, pid, row, self.merge_enabled, sent_back=True)
            if status in ("failed", "canceled", "cancelled"):
                return (f"pipeline {target} already finished: {status} (pipeline {pid}, {sha[:8]}), so "
                        "until=success will not arrive on its own. Fix the cause and push, or retry the "
                        "failed job once, then wait on the new result.")
            return ""
        prefix = self.cfg.review_label_prefix
        is_change = bool(ci and ci.get("predicate") == "change")
        is_success = bool(ci and ci.get("predicate") == "success")
        if not (merged or is_change or is_success) or (parked and is_change):
            return ""                       # parked until=change: its evaluator wakes on any new head
        row = self.gitlab.get_mr(target)
        state = row.get("state") if isinstance(row, dict) else None
        if state in ("merged", "closed", "locked"):
            return ""                       # the evaluator owns these
        if state != "opened":
            raise ValueError("MR state unavailable")
        cause = mr_merge_blocker(row) if merged else ""
        if cause == "need_rebase" and self.merge_enabled and not split_provider(target)[0]:
            cause = ""                      # the merge gate syncs a branch that is only behind
        if cause:
            # a conflict does not resolve itself: only a new head does, made by the MR's owner. A
            # waiter on someone else's MR keeps its wait; the evaluator tells it once whose MR it is
            # (``foreign_mr_notice``) instead of asking it to push into that branch
            if self._foreign_mr_card(a, row, target) is not None:
                return ""
            return self._blocked_merge_text(target, row, cause)
        reviewed = False
        if prefix:                          # the label check can be turned off; the dead-change checks cannot
            labels = row.get("labels")
            if not isinstance(labels, list):
                raise ValueError("MR labels unavailable")
            names = [x.get("name") if isinstance(x, dict) else x for x in labels]
            if not all(isinstance(n, str) for n in names):
                raise ValueError("MR label unreadable")   # unknown shape: the wait stays parked
            reviewed = any(n.startswith(prefix) for n in names)
        sha, pid, status, generation = ci_observation_gen(self.gitlab, "mr", target, row=row)
        if status not in ("success", "manual", "failed", "canceled", "cancelled", "skipped"):
            return ""
        if parked and status == "manual":
            return ""                       # a reviewer or the merge gate may still start its jobs
        if ci and self._result_new_to_agent(a, target, ci, sha, pid, status):
            return ""                       # a result new to the agent: the evaluator wakes on it
        if status in ("failed", "canceled", "cancelled", "skipped"):
            if is_change:
                card = self._foreign_mr_card(a, row, target)
                if card is not None:        # someone else's MR: sent back too, never asked to push
                    return self._foreign_change_text(f"MR {target}: pipeline {pid} ({sha[:8]}) already "
                                                     f"finished: {status}", card, target)
                return self._dead_change_text("MR", target, sha, pid, status)
            # until=merged/success: a red head not yet told is accepted once, so the evaluator's
            # owner notice reaches the agent; the same red head declared again after it would park
            # for good (the notice is given once per head)
            told = self._red_head_delivered(a, target, sha, pid, status, generation)
            if not (told and (is_success or (merged and status in red_merge_statuses(self.merge_enabled)))):
                return ""
            if self._foreign_mr_card(a, row, target) is not None:
                return ""                   # someone else's MR: its owner pushes the new head; the wait stands
            if is_success:
                return self._red_success_text(target, row, sha, pid, status)
            return self._blocked_merge_text(target, row, "red", pid, status)
        if is_success:
            return ""                       # a green or manual head: success may still arrive
        if parked:
            return ""                       # a reviewer may still label the MR: no owner lookup needed
        if not self._owns_mr(a, row, target):
            return ""                       # someone else's MR: its owner may still review it
        if reviewed or not prefix:
            if status == "manual" and is_change:
                return self._dead_change_text("MR", target, sha, pid, status)
            return ""
        if merged and self.merge_enabled and self._ship_on_head(a, row, target):
            return ""                       # the merge gate reads the SHIP verdict on the head, not the label
        until = "merged" if merged else "change"
        return (f"MR {target} has no review label ({prefix}...) and its head pipeline {pid} is {status} "
                f"({sha[:8]}), so nobody will merge it and until={until} will not arrive on its own. "
                "Run the review, then merge with the project's merge tool.")

    def _red_success_text(self, target: str, row: dict, sha: str, pid: int, status: str) -> str:
        """Send-back text for an ``until=success`` wait on an MR whose red head was already told."""
        return (f"MR {target} head {sha[:8]} pipeline {pid} finished: {status} and you were already told; "
                "no new head pipeline comes by itself, so this wait for its success cannot complete on its "
                "own and was sent back. " + blocked_mr_next_step(target, "red", self.merge_enabled,
                                                                  str(row.get("sha") or "")))

    def _red_head_delivered(self, a: Attempt, target: str, sha: str, pid: int, status: str,
                            generation: str) -> bool:
        """The agent was already told that MR ``target``'s head ``sha`` (pipeline ``pid``) finished
        ``status``: by the owner notice of a wait for its merge, by a delivered ``until=change``
        observation, or by a plain wait on the same MR that woke on that result."""
        reader = lambda key: self._ci_delivered(a.task_id, key)   # noqa: E731
        if owner_action_delivered(target, sha, pid, status, reader, generation):
            return True
        if reader(ci_delivery_key(target, pid)) == f"{sha}:{pid}:{status}":
            return True
        prev = a.wait or {}
        return (prev.get("kind") == "mr" and prev.get("target") == target and not typed_wait(prev)
                and (prev.get("seen") or {}).get("mr_pipeline") == f"{pid}:{status}")

    def _blocked_merge_text(self, target: str, row: dict, cause: str, pid: int = 0, status: str = "") -> str:
        """Send-back text for a wait for the merge of an open MR that will not merge as is."""
        sha = row.get("sha") if isinstance(row.get("sha"), str) else ""
        head = f" head {sha[:8]}" if re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", sha) else ""
        if cause == "red":
            what = f":{head} pipeline {pid} finished: {status} and you were already told;"
        elif cause == "conflict":
            what = f"{head} has a merge conflict with its target branch;"
        else:
            what = f"{head} is behind its target branch, which merges fast-forward or semi-linear only;"
        return (f"MR {target}{what} it will not merge as is, so this wait for its merge cannot complete on "
                "its own and was sent back. " + blocked_mr_next_step(target, cause, self.merge_enabled, sha))

    def _delivered_manual_plain_wait(self, a: Attempt, target: str) -> str:
        """Send-back text for a plain ``pipeline`` wait (the default predicate: wake when it
        settles) declared on a pipeline that is still blocked on manual jobs at the same commit
        after that manual state was already delivered. '' = accept: any other status (running,
        pending, a manual stage someone started), a manual state not yet delivered (the wait's
        own seed tells it once), or a target that cannot be read."""
        try:
            row = self.gitlab.get_pipeline(target)
            sha, pid, status, generation = ci_observation_gen(self.gitlab, "pipeline", target, row=row)
            if status != "manual" or not self._manual_state_delivered(a, target, sha, pid, generation):
                return ""
            return manual_pipeline_text(target, sha, pid, row, self.merge_enabled, sent_back=True)
        except Exception as exc:                # noqa: BLE001 - unreadable: the wait stands
            log.info("%s: #%s pipeline wait check failed, wait kept: %r", self.agent.name, a.task8, exc)
            return ""

    def _manual_state_delivered(self, a: Attempt, target: str, sha: str, pid: int, generation: str) -> bool:
        """The agent was already told that pipeline ``target`` (``pid`` at ``sha``) is blocked on
        manual jobs: by an owner notice of an ``until=success`` wait, by a delivered ``until=change``
        observation, or by a plain wait on the same pipeline that woke on that manual state."""
        if owner_action_delivered(target, sha, pid, "manual",
                                  lambda key: self._ci_delivered(a.task_id, key), generation):
            return True
        if self._ci_delivered(a.task_id, ci_delivery_key(target, pid)) == f"{sha}:{pid}:manual":
            return True
        prev = a.wait or {}
        return (prev.get("kind") == "pipeline" and prev.get("target") == target and not typed_wait(prev)
                and (prev.get("seen") or {}).get("pipeline") == "manual")

    def _result_new_to_agent(self, a: Attempt, target: str, ci: dict, sha: str, pid: int, status: str) -> bool:
        """The observation differs from the declared baseline and was never delivered to the agent."""
        if (sha, pid, status) == (ci["sha"], ci["pipeline"], ci["status"]):
            return False
        return self._ci_delivered(a.task_id, ci_delivery_key(target, pid)) != f"{sha}:{pid}:{status}"

    @staticmethod
    def _foreign_change_text(head: str, card: str, target: str = "") -> str:
        """Send-back text for an until=change wait on the red head of someone else's MR ``target`` (``card``:
        its owner card, '' when none was found): only the owner's push or retry changes it."""
        return (f"{head} and you were told, so until=change will not arrive by itself: nothing changes "
                "without the MR owner's push or retry. This wait was sent back. "
                + foreign_mr_next_step(card, target))

    @staticmethod
    def _dead_change_text(kind: str, target: str, sha: str, pid: int, status: str) -> str:
        """Bounce text for an until=change wait on a head that only the agent's own action can move."""
        new = "`after=<full-head-sha>:<pipeline-id>:running`"
        if status == "manual":
            return (f"{kind} {target}: pipeline {pid} ({sha[:8]}) is blocked on manual jobs, so until=change will "
                    "not arrive on its own: nothing changes without your action. Run your merge wrapper or "
                    f"start the job, then wait on the new state ({new}, or until=success).")
        if status in ("failed", "canceled", "cancelled"):
            return (f"{kind} {target}: pipeline {pid} ({sha[:8]}) already finished: {status}, so until=change "
                    "will not arrive on its own: nothing changes without a push or a retry. Fix the cause "
                    f"and push, or retry the failed job once, then wait on the new state ({new}); if the fix "
                    f"is another card's code: {foreign_code_wait()}.")
        return (f"{kind} {target}: pipeline {pid} ({sha[:8]}) already finished: {status}, so until=change "
                "will not arrive on its own: nothing changes without your action. Act on the result "
                f"(merge, hand over), or push and wait on the new state ({new}).")

    def _owns_mr(self, a: Attempt, row: dict, target: str) -> bool:
        """The MR belongs to this task: linked to it, naming its id in the title, description
        or source branch, or authored by this agent's GitLab user (``gitlab_username``): an agent
        that opened the MR itself often neither links it nor names the task in it. Authorship
        does not count when the MR is linked in Mesh to another card (``_mr_cards_elsewhere``):
        one lane often holds both cards, and that card has its own reviewer and merge gate."""
        if target in gitlab_mr_targets(self.mesh.vcs_links(a.task_id), self.gitlab.base_url):
            return True
        if re.search(rf"(?<![0-9a-f]){re.escape(a.task8)}(?![0-9a-f])", self._mr_text(row), re.IGNORECASE):
            return True
        mine = (self.agent.gitlab_username or "").casefold()
        author = row.get("author")
        username = author.get("username") if isinstance(author, dict) else None
        if not (mine and isinstance(username, str) and username.casefold() == mine):
            return False
        return not self._mr_cards_elsewhere(a, row, target, first=True)

    def _foreign_mr_card(self, a, row: dict | None, target: str) -> str | None:
        """None when MR ``target`` is this task's own (``_owns_mr``); otherwise the 8-hex id of the
        card it is linked to in Mesh (``_mr_cards_elsewhere``), '' when none is found. ``row``: the
        MR as read, None to read it. Decides who hears the owner notice of a red or conflicting MR:
        told to every waiter, a task that only waited for another card's MR pushed the same fix
        into that card's branch while its owner pushed its own. ``a``: anything with ``task_id`` and
        ``task8``. A failed read raises: the caller keeps the wait and the notice stays due."""
        if row is None:
            row = self.gitlab.get_mr(target)
        if not isinstance(row, dict):
            raise ValueError("MR unavailable")
        if self._owns_mr(a, row, target):
            return None
        cards = self._mr_cards_elsewhere(a, row, target, first=True)
        return cards[0][:8].lower() if cards else ""

    @staticmethod
    def _mr_text(row: dict) -> str:
        return " ".join(str(row.get(k) or "") for k in ("title", "description", "source_branch"))

    def _mr_cards_elsewhere(self, a: Attempt, row: dict, target: str, first: bool = False) -> list[str]:
        """Ids of the other cards the MR is linked to in Mesh (vcs link); with ``first`` only the
        first one found (enough to tell the MR is not this task's). Candidates: the 8-hex ids its
        title, description or source branch names (the card an MR delivers is named there), then
        this agent's other open cards; at most ``MR_CARD_PROBES`` of them are read. An id that names
        no card this agent can read (a commit fragment, a date, a card of another workspace: Mesh
        answers 403 for those) is skipped; any other Mesh error raises: the caller keeps the wait."""
        names = [m.group(0).lower() for m in CARD_ID8.finditer(self._mr_text(row))]
        others = [x.task_id for x in self.store.by_state(self.agent.name, OPEN) if x.task_id != a.task_id]
        seen, out, probes = {a.task8.lower()}, [], 0
        for cand in names + others:
            if cand[:8].lower() in seen:
                continue
            seen.add(cand[:8].lower())
            if probes >= MR_CARD_PROBES:
                break
            probes += 1
            tid = cand
            if len(cand) == 8:
                try:
                    tid = str(self.mesh.task_by_short(cand).get("id") or "")
                except MeshError as e:
                    if e.status in (400, 403, 404, 409, 410):
                        continue                # no card this agent can read, or an ambiguous id
                    raise
            if tid and tid != a.task_id and target in gitlab_mr_targets(self.mesh.vcs_links(tid),
                                                                         self.gitlab.base_url):
                out.append(tid)
                if first:
                    break
        return out

    def _ship_on_head(self, a: Attempt, row: dict, target: str) -> bool:
        """The newest review verdict naming the MR's head across its cards (this task and the other
        cards the MR is linked to) is SHIP: what the merge gate reads (``Verify: SHIP @<sha>``), not
        a label. A newer DO-NOT-SHIP on any of them wins over an older SHIP on another. A verdict
        without a commit does not count; the agent's own comment counts only as a plain verdict line
        (``review_own_verdict_pattern``), as in ``_verdict_event``."""
        sha = str(row.get("sha") or "").lower()
        if not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", sha):
            return False
        theirs, mine = self._verdict_re(), self._verdict_re(own=True)
        newest: tuple[dt.datetime, str] | None = None
        for tid in [a.task_id] + self._mr_cards_elsewhere(a, row, target):
            for c in reversed(self.mesh.comments(tid, limit=100)):
                body = c.get("body") or ""
                if body.startswith("[runner"):
                    continue
                author = c.get("author_id") or (c.get("author") or {}).get("id")
                pattern = mine if author == self.agent_id else theirs
                if pattern is None:
                    continue
                verdicts = []
                for m in pattern.finditer(body):
                    line = verdict_line(body, m)[0]
                    named = (m.groupdict().get("sha") or "").lower()
                    if named and sha.startswith(named) and not ENUMERATED_VERDICTS.search(line):
                        verdicts.append(m.groupdict().get("verdict") or "")
                if verdicts:
                    at = parse_time(c.get("created_at"))
                    if at is None:
                        if verdicts[-1] != "SHIP":
                            return False        # a rejection of unknown age is not outranked
                    elif newest is None or at > newest[0]:
                        newest = (at, verdicts[-1])
                    break                       # this card's newest verdict on the head
        return newest is not None and newest[1] == "SHIP"

    def _bind_ci_attempt(self, outcome: Outcome, at: str) -> Outcome:
        """Capture job identity once, before declaration checks or wait persistence.

        Mesh's wait id is the generation; fallback provenance also survives a
        repeated settlement of the same outcome after a process restart.
        """
        ci = outcome.extra.get("ci_change")
        if outcome.kind not in ("pipeline", "mr") or not ci or ci.get("attempt") or self.gitlab is None:
            return outcome
        generation = outcome.typed.get("wait_id") or outcome.typed.get("id") or at
        if not generation:
            return outcome
        try:
            attempt = ci_attempt_baseline(self.gitlab, outcome.kind, outcome.target, ci, at, generation)
        except Exception as exc:  # retry identity capture from the same persisted baseline
            log.warning("%s: CI wait check failed, wait kept: attempt baseline unavailable for %s: %s",
                        self.agent.name, outcome.target, type(exc).__name__)
            attempt = {"generation": generation, "since": at, "pending": True}
        bound = {**ci, "generation": generation}
        if attempt:
            bound["attempt"] = attempt
        return dataclasses.replace(outcome, extra={**outcome.extra, "ci_change": bound})

    def _forget_spent_ci_delivery(self, a: Attempt, outcome: Outcome) -> None:
        """A retried pipeline keeps its id and returns to a state the agent was already told about
        (failed, retried, failed again). The durable delivery of the earlier result would swallow the
        second one: when the accepted wait's baseline is the current observation and the stored
        delivery is a different result, that delivery is spent and is dropped."""
        ci = outcome.extra.get("ci_change")
        if outcome.kind not in ("pipeline", "mr") or not ci or ci.get("attempt") or self.gitlab is None:
            return
        try:
            sha, pid, status = ci_observation(self.gitlab, outcome.kind, outcome.target)
            if (sha, pid, status) != (ci["sha"], ci["pipeline"], ci["status"]):
                return
            key = ci_delivery_key(outcome.target, pid)
            delivered = self._ci_delivered(a.task_id, key)
            if delivered and delivered != f"{sha}:{pid}:{status}":
                self.store.mark(self.agent.name, a.task_id, key, "")
                log.info("%s: #%s spent CI delivery dropped (%s, now %s)", self.agent.name, a.task8,
                         delivered.rsplit(":", 1)[-1], status)
        except Exception as exc:                # noqa: BLE001 - unreadable: keep the delivery
            log.warning("%s: #%s CI delivery reset failed, kept: %r", self.agent.name, a.task8, exc)

    def _card_wait_told(self, a: Attempt, outcome: Outcome) -> str:
        """Text for a ``card`` wait on X when X itself waits on a timer, a measurement window, a
        person or a review (a human gate): these release gates do not hold
        development. '' = accept: X runs, waits on a pipeline/mr/card (code is coming), is an
        epic/umbrella, is closed, or is unknown to this store. A release-batch / kind:release card
        waiting on X is accepted whatever X waits for: it holds only the release gate. So is a
        kind:review card: its own part is done, what is left is the independent verdict, and
        sending that wait back wakes the finished review part again with no new event.
        A wait for X ``until=accepted|deployed|shipped`` is accepted too: it names a release gate
        itself, not development. And a timer on X that is a published external event (its
        ``on=time`` stored an event and a source) is not a measurement window: X moves when that
        event happens, so a plain wait on it stands. Nor is a question X put to an agent
        (``ask_agent``, see ``_asks_an_agent``), this waiter included: an agent answers it and X
        runs on; only a human gate on X makes it a person's. The text names what X waits for
        (``ask_human → @owner``, ``decision → @lead``, ``time until …``).
        It is told once per (this task, X's state): the same wait declared again while X's wait
        has not changed is accepted, since a second wake brings no new event; a new wait or gate
        on X tells it once more."""
        if outcome.kind != "card" or not outcome.target:
            return ""
        if (outcome.extra or {}).get("card_condition") in ("accepted", "deployed", "shipped"):
            return ""
        if (outcome.extra.get("card_condition") == "artifact_published"
                and str(outcome.extra.get("card_criterion") or "").strip()):
            # A named technical result can arrive independently of the target's release gate.
            # Keep the declared edge; only Mesh evidence can satisfy its condition.
            return ""
        try:
            target = [x for x in self.store.open_on_task(str(outcome.target)) if x.task_id != a.task_id]
            if not target:
                return ""
            idle = ""
            state = []
            for x in target:
                w = x.wait or {}
                kind = w.get("kind")
                ext = w.get("external_time") if kind == "time" else None
                if x.state == "waiting" and isinstance(ext, dict) and ext.get("event") and ext.get("source"):
                    return ""                    # X waits for a published external event
                handle = "@" + str(w.get("handle") or "?").lstrip("@")
                gate = ""
                if x.state == "waiting" and kind == "decision" and self._asks_an_agent(w):
                    t = self._task(x.task_id)
                    if not (t and t.get("human_gate")):
                        return ""                # X waits for an agent's answer, not a person's
                    idle = idle or f"a person (human gate; decision → {handle})"
                    g = t.get("human_gate_info") if isinstance(t.get("human_gate_info"), dict) else {}
                    gate = str(g.get("marker_comment_id") or g.get("marker_created_at") or t.get("updated_at") or "")
                elif x.state == "waiting" and kind in ("time", "decision", "blocking"):
                    idle = idle or (f"the timer or the measurement window (time until {w.get('until') or '?'})"
                                    if kind == "time" else
                                    f"a person (ask_human → {handle})" if kind == "blocking" else
                                    f"a person (decision → {handle})")
                if x.state == "waiting" and kind in ("time", "decision", "blocking"):
                    state.append("|".join(str(v or "") for v in (
                        x.id, kind, w.get("target"), w.get("handle"), w.get("until"),
                        w.get("mesh_wait_id") or w.get("decision_request_id") or w.get("human_gate_ref"),
                        gate)))
                elif x.state == "ready":
                    t = self._task(x.task_id)
                    if not (t and t.get("human_gate")):
                        return ""
                    idle = idle or "a person (human gate)"
                    # the gate's own identity: a gate cleared and raised again is a new state
                    g = t.get("human_gate_info") if isinstance(t.get("human_gate_info"), dict) else {}
                    state.append("|".join(str(v or "") for v in (
                        x.id, "gate", g.get("marker_comment_id") or g.get("marker_created_at")
                        or t.get("updated_at"))))
                else:
                    return ""                    # running, or waiting for code (pipeline/mr/card/queue)
            t = self._task(target[0].task_id)
            labels = {str(l.get("name") if isinstance(l, dict) else l).casefold() for l in (t or {}).get("labels") or []}
            if not t or labels & {"epic", "umbrella"}:
                return ""
            # the waiting card is a release step (no code left, only the release gate: QA, live
            # acceptance, a person's access): those gates attach to release
            me = self._task(a.task_id)
            mine = {str(l.get("name") if isinstance(l, dict) else l).casefold() for l in (me or {}).get("labels") or []}
            if mine & {"release-batch", "kind:release", "kind:review"}:
                return ""
            told = f"{outcome.target}:" + ";".join(sorted(state))
            if not self.store.claim(self.agent.name, a.task_id, "idle_card_told", told):
                log.info("%s: #%s card wait on #%s accepted: already told, #%s has not changed",
                         self.agent.name, a.task8, outcome.target, outcome.target)
                return ""
            return (f"#{outcome.target} itself waits for {idle}; a release gate does not "
                    "hold development. Do your part now, or name the code in it that you need and wait "
                    "for its merge (`wait_for on=mr project_path=<group>/<project> mr_iid=<iid> until=merged`).")
        except Exception as exc:                 # noqa: BLE001 - an unreadable target: the wait stands
            log.warning("%s: #%s card wait check failed, wait kept: %r", self.agent.name, a.task8, exc)
            return ""

    def _drop_sent_back_card_wait(self, a: Attempt, outcome: Outcome, why: str) -> None:
        """End what Mesh recorded for a card wait the runner sends back at its declaration. It is never
        armed, so no wake would end it: its Mesh wait is resolved as cancelled with ``why``, then the
        blocks edge Mesh made for it is removed if the receipt says this wait owns it. Left alone, an
        until=deployed edge on a closed target is never released and the card reads as waiting on it; an
        edge on a target that waits for a person holds the card (``held: blocked by``) after its session
        ends, a gate it never declared.
        A resolve another wait of this card still has pending is not overwritten: the next outcome ends
        this wait in Mesh anyway. Bookkeeping only: a failure never holds the send-back."""
        wait_id = str(outcome.typed.get("wait_id") or "")
        if not wait_id:
            return
        try:
            pending = self._wait_resolve_record(self.store.mark(self.agent.name, a.task_id, self.WAIT_RESOLVE))
            if pending is None or pending["wait"] == wait_id:
                self._queue_wait_resolve(a, wait_id, "cancelled", why)
            wait = {"kind": "card", "target": outcome.target, "mesh_wait_id": wait_id,
                    "card_condition": (outcome.extra or {}).get("card_condition") or "",
                    "card_dependency": (outcome.extra or {}).get("card_dependency")}
            self.effects.end_unarmed_card_wait(a, wait, f"sent back: {why[:120]}")
        except Exception as e:                   # noqa: BLE001 - bookkeeping never blocks the send-back
            log.warning("%s: #%s sent-back wait %s not ended in Mesh: %r", self.agent.name, a.task8,
                        wait_id[:8], e)

    def _deployed_wait_told(self, a: Attempt, outcome: Outcome) -> str:
        """Text for a card wait ``until=deployed`` on X when an open or merged merge request of X is in a
        repository the deploy inventory lists without a live-commit source (``type: none``). Mesh
        releases ``deployed`` only once every such merge request carries a deploy record, and nothing
        writes one there: the runner would hold the card on that edge for good. '' = accept: no
        inventory configured or readable, no merge request of X in such a repository (or it already
        carries a record), X unreadable. Told once per (this task, X, those merge requests): the same
        wait declared again is accepted, the owner may record the deploy by hand."""
        if (outcome.kind != "card" or not outcome.target or not self.cfg.deploy_inventory
                or (outcome.extra or {}).get("card_condition") != "deployed"):
            return ""
        try:
            repos = deploy_inventory.load(self.cfg.deploy_inventory)
            if repos is None:
                log.warning("%s: #%s deploy inventory %s unreadable, until=deployed wait kept",
                            self.agent.name, a.task8, self.cfg.deploy_inventory)
                return ""
            target = self.mesh.task_by_short(str(outcome.target))
            tid = (target or {}).get("id")
            if not tid:
                return ""
            gaps: list[str] = []
            mrs: list[str] = []
            for link in self.mesh.vcs_links(tid):
                if (not isinstance(link, dict) or link.get("deployed_at") or link.get("status") == "closed"
                        or link.get("link_type") not in ("pr", "pull_request", "mr", "merge_request")):
                    continue
                m = GITLAB_MR_URL.match(str(link.get("url") or ""))
                why = deploy_inventory.never_deployed(m[2], repos) if m else ""
                if why:
                    mrs.append(f"{m[2]}!{m[3]}")
                    if why not in gaps:
                        gaps.append(why)
            if not gaps:
                return ""
            told = f"{outcome.target}:deployed:" + ",".join(sorted(mrs))
            if not self.store.claim(self.agent.name, a.task_id, "deployed_wait_told", told):
                log.info("%s: #%s until=deployed wait on #%s accepted: already told", self.agent.name,
                         a.task8, outcome.target)
                return ""
            return (f"#{outcome.target} never becomes `deployed`: " + "; ".join(gaps) + ". No deploy is "
                    f"recorded for {', '.join(mrs)}, so this wait would never end. Wait for what does change: "
                    f"its merge request merging ({mr_merged_wait(mrs[0])}), or stack your branch on its "
                    "branch. If you deploy it by hand, record that deploy on the link and declare this wait "
                    "again.")
        except Exception as exc:                 # noqa: BLE001 - an unreadable target: the wait stands
            log.warning("%s: #%s until=deployed check failed, wait kept: %r", self.agent.name, a.task8, exc)
            return ""

    def _asks_an_agent(self, w: dict) -> bool:
        """A ``decision`` wait addressed to an agent: an ``ask_agent`` request, the agent recipient
        effects filed it for, a question redirected to the lead, or a handle that is a workspace
        agent (this runner's own agent included: X may wait for the waiter's own answer). A person
        ask and a wait with no handle are not. A roster failure propagates: the caller keeps the
        wait, an unknown addressee is never taken for a person."""
        if w.get("person_ask"):
            return False
        if w.get("decision_request_id") or w.get("recipient_id"):
            return True
        handle = str(w.get("handle") or "").lstrip("@")
        if not handle:
            return False
        if handle.casefold() == self.agent.name.casefold():
            return True
        return bool(self.effects._resolve_agent(handle, self.me))

    def _ci_delivered(self, task_id: str, key: str) -> str:
        mark = self.store.mark(self.agent.name, task_id, key)
        return Delivered(mark[0], mark[1]) if mark else ""

    def _own_declared_wait(self, task: dict) -> Outcome | None:
        """The wait this agent still holds on the card in Mesh (its typed ``wait_for`` / ``ask_human`` /
        ``ask_agent``), as an Outcome; None when it holds none, Mesh cannot be read, or the wait is one this
        runner does not act on. Text in the agent's comments is not read."""
        try:
            wait = self.mesh.active_wait(task["id"], self.agent_id)
        except (MeshError, OSError):
            return None
        if not isinstance(wait, dict) or not wait.get("id"):
            return None
        declared = from_typed({"kind": "wait", "wait_id": wait["id"]}, wait, now(), task["id"][:8],
                              merge=self.merge_enabled)
        if declared.extra.get("ci_default") or declared.extra.get("mr_default"):
            declared = self._default_baseline(declared)
        return declared if declared.kind != "unparsed" else None

    def _review_event(self, task: dict, since: dt.datetime, declared: Outcome | None, comments: list[dict]) -> str:
        """What happened on this task after ``since`` that the agent has not seen
        ('' = nothing): a review verdict, someone else's comment, a change on its linked merge requests
        (merged, closed, a new head, a pipeline finished), or the wait the agent still holds in Mesh
        (``declared``, see ``_own_declared_wait``) being over."""
        if not hasattr(self, "_review_ci_delivery"):
            self._review_ci_delivery = {}
            self._review_ci_observation = {}
        self._review_ci_delivery.pop(task["id"], None)
        if declared and declared.kind == "blocking":
            # a question to a human: only a person's answer (a comment) or the gate it raised
            # being lifted ends it. Under a standing human_gate, agent/bot notes (alerts,
            # @-mentions) do not wake it. When no gate is set on this path (the card went to
            # review in the same turn), "no gate" says nothing; only a seen set -> cleared does.
            foreign = foreign_comments(comments, self.agent_id, since)
            if task.get("human_gate"):
                foreign = [x for x in foreign if is_human_comment(x)]
            c = foreign[-1] if foreign else None
            if c:
                who = c.get("author_name") or (c.get("author") or {}).get("name") or "someone"
                return f"{who} commented: {(c.get('body') or '')[:300]}"
            if task.get("human_gate"):
                self.store.mark(self.agent.name, task["id"], "gate_seen", "1")
                return ""
            seen = self.store.mark(self.agent.name, task["id"], "gate_seen")
            seen_at = parse_time(seen[1]) if seen else None
            return "the human gate on your question was lifted" if seen_at and seen_at > since else ""
        try:
            links = self.mesh.vcs_links(task["id"])
        except MeshError:
            links = []
        gl = _GitLabReads(self) if self.gitlab else None
        targets = [("mr", t) for t in gitlab_mr_targets(links, self.gitlab.base_url)] if gl else []
        event = self._verdict_event(comments, since, lambda: self._heads(targets, gl))
        if event:
            return event
        c = foreign_comment(comments, self.agent_id, since)
        if c:
            who = c.get("author_name") or (c.get("author") or {}).get("name") or "someone"
            return f"{who} commented: {(c.get('body') or '')[:300]}"
        if declared and typed_wait(declared.extra):
            self._review_ci_observation[task["id"]] = "unknown"
            try:
                observation = {}
                event = typed_event(gl, declared.kind, declared.target, declared.extra,
                                    lambda key: self._ci_delivered(task["id"], key), observation)
                self._review_ci_observation[task["id"]] = "changed" if event else "unchanged"
                if event:
                    self._review_ci_delivery[task["id"]] = observation
                return event
            except Exception:
                log.info("%s: #%s typed VCS wait UNKNOWN; baseline retained", self.agent.name, task["id"][:8])
                return ""
        event = vcs_event(links, since, SELF_ECHO)
        if event:
            return event
        if declared and declared.kind in ("pipeline", "mr"):
            if gl and (declared.kind, declared.target) not in targets:
                targets.insert(0, (declared.kind, declared.target))
        elif declared and declared.is_wait:
            wait = {"kind": declared.kind, "target": declared.target, "handle": declared.handle,
                    "until": declared.until.isoformat() if declared.until else "", "since": iso(since),
                    "started": iso(since)}
            event = wake_check(self.mesh, self.cats, None, task, wait, self.agent_id, [], now(),
                               max_wait=dt.timedelta(days=3650))
            if event:
                return f"your {declared.line.strip()[:120]} is over: {event}"
        for kind, target in targets:
            try:
                event = changed_since(gl, kind, target, since, SELF_ECHO)
            except _GitLabDown:
                break
            except Exception as e:        # unreadable: no event, the hold stands
                log.info("%s: #%s %s %s unreadable: %s", self.agent.name, task["id"][:8], kind, target, e)
                continue
            if event:
                return event
        return ""

    @staticmethod
    def _qa_infra_refusal(reason: str) -> bool:
        # Finite machine tags only: unknown classes are not reviewer/capacity verdicts.
        # A route sibling's missing pool/controller evidence can recover off-card, and so can a
        # route/quota refusal (a routing rule change, a restored pool, a quota reset).
        return bool(re.match(
            r"^(?:route: )?(?:qa_no_selection:(?:sibling_evidence_unknown|no_available_route)(?:\s|$)"
            r"|qa_(?:artifact_unresolved|fail_closed):)", reason))

    def _unstartable_hold(self, task: dict, comments: list[dict]) -> str:
        """A refused review sleeps until a comment or its bounded retry.
        Infrastructure recovery can happen without changing the card; reviewer absence cannot."""
        stuck = self.store.mark(self.agent.name, task["id"], "review_unstartable")
        if stuck and stuck[0] and self.cfg.review_gate_hold_minutes <= 0:
            self.store.mark(self.agent.name, task["id"], "review_unstartable", "")      # the feature was turned off
            stuck = None
        if not (stuck and stuck[0]):
            return ""
        infra = self._qa_infra_refusal(stuck[0])
        label = "QA infrastructure unavailable" if infra else "no reviewer could start it"
        held_since = parse_time(stuck[1]) or now()
        retry = dt.timedelta(minutes=self.cfg.review_unstartable_retry_minutes)
        tid = task["id"]
        if foreign_comment(comments, self.agent_id, held_since) is None:
            if retry <= dt.timedelta(0) or now() - held_since < retry:
                if retry > dt.timedelta(0):          # a cached hold must not outlive the retry moment
                    left = (held_since + retry - now()).total_seconds()
                    self._hold_deadline[tid] = time.monotonic() + max(left, 0)
                return f"review: {label}; waits for a new comment or a retry"
            sig = self.store.mark(self.agent.name, tid, "review_unstartable_sig")
            # Probe infrastructure again after the retry even if card metadata did not change.
            # The ordinary reviewer-absence hold still needs an observable card change.
            if not infra and sig and sig[0] and sig[0] == self._review_state_sig(task):
                # the retry moment came but nothing on the card moved: the gate would say the same
                self._hold_deadline[tid] = time.monotonic() + retry.total_seconds()
                return "review: no reviewer could start it; waits for a new comment or a change on the card"
            # a retry on a changed card: the streak stays, so a refusal is one hold, not a new grace window
            streak = self.store.mark(self.agent.name, tid, "review_gate_hold")
            if streak and streak[0]:
                self.store.mark(self.agent.name, tid, "review_gate_hold", streak[0])
        else:
            self.store.mark(self.agent.name, tid, "review_gate_hold", "")
            self.store.mark(self.agent.name, tid, "review_gate_hold_n", "")
        self.store.mark(self.agent.name, tid, "review_unstartable", "")
        self.store.mark(self.agent.name, tid, "review_unstartable_sig", "")
        return ""

    @staticmethod
    def _review_state_sig(task: dict) -> str:
        """What a retry of a refused review can depend on, read off the card: its status, assignee and labels."""
        labels = sorted(str(l.get("name") if isinstance(l, dict) else l) for l in task.get("labels") or [])
        return json.dumps([task.get("status_id") or task.get("status") or "", task.get("assignee_id") or "", labels])

    def _review_hold(self, task: dict) -> str:
        """The queue feeder's review rules: a card this agent just sent to review waits 10 min;
        the agent's own work waits for someone else to review it, until something it
        has not seen happens (a comment, a verdict, its MR merged or its pipeline done,
        its own wait over): then it is fed once with what changed. Past
        ``review_own_hold_hours`` with nothing, it is fed once to route it on. At no age
        is the author given the accept protocol on its own work unless someone else
        commented or a SHIP verdict came since. Once fed it is not fed again for a day
        unless someone else wrote on it."""
        self._review_why.pop(task["id"], None)
        comments = self._comments(task["id"])
        standing = self._unstartable_hold(task, comments)
        if standing:
            return standing
        updated = parse_time(task.get("updated_at"))
        last = comments[-1] if comments else {}
        last_author = last.get("author_id") or (last.get("author") or {}).get("id")
        if updated and now() - updated < REVIEW_MIN_AGE and last_author == self.agent_id:
            return "review: just sent by this agent"
        fed = self.store.mark(self.agent.name, task["id"], "review_fed")
        fed_at = parse_time(fed[1]) if fed else None
        ending = self._review_ending(fed[0]) if fed_at else ""
        if ending == "none":
            # the fed review ended without anything it decided (a harness error, an unknown attempt
            # closed by the quiet rule or an operator, no readable outcome): nobody reviewed the card,
            # so it is fed again now, not after the refeed window. Review starts are not under the
            # work start cap, so the same cap bounds these refeeds here; past it the card goes up.
            cap = self.cfg.daily_start_cap
            if cap:
                held = self._review_cap_hold(task, comments, cap)
                if held:
                    return held
            if self.store.claim(self.agent.name, task["id"], "review_refeed_unverdicted", fed[0]):
                log.info("%s: #%s review fed again: attempt %s ended without a verdict",
                         self.agent.name, task["id"][:8], fed[0][:8])
            fed_at = None
        elif ending == "verdict" and review_cap.clear_streak(self.store, self.agent.name, task["id"]):
            log.info("%s: #%s review verdict: the run of review hand-ups is over", self.agent.name, task["id"][:8])
        hours = self._own_hold_hours()
        own = self._own_work(task["id"], comments)
        declared = self._own_declared_wait(task) if own else None
        own_typed = bool(declared and typed_wait(declared.extra))
        if own and (own_typed or not (fed_at and fed_at > own[1])):
            event_since = max(own[1], fed_at) if own_typed and fed_at else own[1]
            event = self._review_event(task, event_since, declared, comments)
            if event:
                # the next step is the author's (merge, acceptance, a fix, a new request): fed
                # once with what changed; after that the refeed rule below decides. Only a
                # reviewer's word (someone else's comment, a SHIP verdict) lets it accept.
                reviewed = (event.startswith("review verdict SHIP ")
                            or foreign_comment(comments, self.agent_id, own[1]) is not None)
                self._review_why[task["id"]] = {"event": event, "since": iso(own[1])}
                # durable (survives a restart): the hold below says so and never retries a rejection
                self.store.mark(self.agent.name, task["id"], "review_rejected",
                                "1" if event.startswith("review verdict DO-NOT-SHIP ") else "0")
                if getattr(self, "_review_ci_delivery", {}).get(task["id"]):
                    self._review_why[task["id"]]["ci_delivery"] = self._review_ci_delivery[task["id"]]
                if not reviewed:
                    self._review_why[task["id"]]["unreviewed_hours"] = self._hours_since(own[1])
                return ""
            if own_typed and getattr(self, "_review_ci_observation", {}).get(task["id"]) == "unknown":
                return "review: typed VCS wait UNKNOWN; baseline retained"
            if now() - own[1] < dt.timedelta(hours=hours):
                return "review: the agent's own work; waits for someone else to review it"
            if self._own_wait_pending(declared, own[1]):
                # the card went to review without the author (its MR merged mid-turn) and the
                # author's last word is a WAIT that is not over: that wait stands. Feeding it as
                # a QA launch of its own work is refused by the gate (author = reviewer) every
                # 10 min; _review_event above already wakes it when the wait ends.
                return "review: the agent's own declared wait is not over"
            # nobody looked at it for the whole window: the author routes it, not accepts it
            self._unreviewed(task, own[1])
            return ""
        rejected = self.store.mark(self.agent.name, task["id"], "review_rejected")
        if fed_at and rejected and rejected[0] == "1" and not foreign_comment(comments, self.agent_id, fed_at):
            # a rejection is never retried: not after a restart, not after the refeed window;
            # only a new comment from someone else reopens it
            return "review: already reviewed (DO-NOT-SHIP); waits for a new comment"
        if fed_at and now() - fed_at < self._refeed_max() and not foreign_comment(comments, self.agent_id, fed_at):
            return "review: already reviewed; waits for a new comment"
        if (own and not foreign_comment(comments, self.agent_id, own[1])
                and not self._ship_since(task, comments, own[1])):
            self._unreviewed(task, own[1])         # fed again later: still its own, still unreviewed
        return ""

    def _ship_merge_wait(self, task: dict, mode: str = "review") -> bool:
        """A reviewer's SHIP verdict on the head of the card's one open merge request has reached the author:
        its next step is ``wait_for on=merge`` on that head, and the merge gate runs from a waiting attempt
        without a session. The runner declares that wait itself, as this agent through its own checkout, and
        parks a sessionless attempt on it; its first wake check, and so the gate, runs at once in the same
        tick. The author's session starts
        only on the gate's answer (merged, refused, the head moved), with that event (``_resume_one``).

        Two ways the verdict reaches the author, one rule for both:
        - ``review``: the card stayed in review and the review feed (``_review_hold``) is about to give it
          to the author with that verdict;
        - ``work``: the reviewer handed the card back (todo / in progress) and the work start would open
          the author's session on it; the verdict is the newest one since the author's own last work.
        False = not this case, or the declaration failed: the author's session starts as before. Never for
        the author's own verdict, a gated card, a paused lane, a verdict someone else spoke after (the
        author reads that in a session), or a second time for the same verdict."""
        tid = task["id"]
        if not self.merge_enabled or task.get("human_gate") or self.paused():
            return False
        if mode == "review":
            fed = str((self._review_why.get(tid) or {}).get("event") or "")
            if not fed.startswith(SHIP_PREFIX):
                return False
            since = parse_time((self._review_why.get(tid) or {}).get("since"))
            comments = self._comments(tid)
        elif mode == "work":
            if self.store.previous_work(self.agent.name, tid, "") is None:
                return False                   # the lane never worked on it: no verdict of its work to merge
            fed = ""
            comments = self._comments(tid)
            own = self._own_work(tid, comments)
            since = own[1] if own else None
        else:
            return False
        if since is None:
            return False
        hit: list = []
        event = self._verdict_event(comments, since, lambda: self._task_heads(tid), hit)
        if not event.startswith(SHIP_PREFIX) or not hit or (fed and event != fed):
            return False
        verdict = hit[0]
        signature = f"{verdict.get('id') or verdict.get('created_at') or ''}|{event}"[:400]
        seen = self.store.mark(self.agent.name, tid, SHIP_MERGE_MARK)
        if seen and seen[0] == signature:
            return False                       # once per verdict: declared or refused already
        by = verdict.get("author_id") or (verdict.get("author") or {}).get("id")
        who, _, line = event[len(SHIP_PREFIX):].partition(": ")
        if by == self.agent_id or who.strip().casefold() in {h.casefold() for h in (*self.own_handles,
                                                                                      self.agent_id) if h}:
            return False                       # the author's own verdict passes no merge gate
        after = comments[comments.index(verdict) + 1:] if verdict in comments else []
        for c in after:
            author = c.get("author_id") or (c.get("author") or {}).get("id")
            if author not in (by, self.agent_id) and not (c.get("body") or "").startswith("[runner"):
                return False                   # someone else spoke after the verdict: the author reads it
        named = SHIP_SHA.search(line)
        target = self._ship_merge_target(task, named.group(1).lower()) if named else None
        if target is None:
            return False
        project, iid, head = target
        after = self._ship_order_carry(task, f"{project}!{iid}")
        if after is None:
            # the merge wait replaces the author's wait in Mesh: one not read is never replaced (and its
            # order never lost); the runner declares nothing and the verdict goes the ordinary way
            log.info("%s: #%s SHIP: the author's wait cannot be read; no runner merge wait, the author reads "
                     "the verdict", self.agent.name, task["id"][:8])
            return False
        state, why = self._ship_order_state(task, after)
        if state == merge_order.BROKEN:
            # declared all the same: the gate's first check wakes the author with the reason
            note = (f"SHIP @{head[:12]}: the merge order cannot be met ({why[:300]}); the merge gate does not run "
                    "(declared by the runner on the verdict)")
        elif state in (merge_order.HELD, merge_order.MISSING):
            note = (f"SHIP @{head[:12]}: the merge gate waits for the merge order ({why[:300]}) and starts once it is "
                    "met (declared by the runner on the verdict)")
        else:
            note = f"SHIP @{head[:12]}: the merge gate runs now (declared by the runner on the verdict)"
        outcome = from_typed({"kind": "wait"}, {"kind": "merge", "project_path": project, "mr_iid": iid,
                                                "after_sha": head, "note": note}, now(), task["id"][:8], merge=True)
        if outcome.kind != "merge":
            return False
        if after:
            outcome.extra["merge"]["after"] = after
        try:
            a = self.store.create(self.agent.name, task["id"], self.agent.harness, task.get("title", ""),
                                  mode=mode)
        except sqlite3.IntegrityError:
            return False
        if not self._acquire(a):
            self.life.to_aborted(a, note="runner merge wait: checkout refused")
            return False
        try:
            res = self.mesh.wait_for(task["id"], {"on": "merge", "project_path": project, "mr_iid": iid,
                                                  "after_sha": head, "note": note, "session_id": a.id})
        except (MeshError, OSError) as e:
            log.info("%s: #%s runner merge wait refused (%s); the author is fed", self.agent.name, task["id"][:8], e)
            # once per verdict: the ordinary path takes over
            self.store.mark(self.agent.name, tid, SHIP_MERGE_MARK, signature)
            self._finish(self.store.get(a.id) or a, "aborted", f"runner merge wait refused: {e}"[:300])
            return False
        self.store.update(a, checkout={})        # Mesh released it with the declaration
        row = (res or {}).get("wait") or {}
        started = iso()
        wait = {"kind": "merge", "target": outcome.target, "handle": "", "line": outcome.line[:400], "until": "",
                "since": str(row.get("created_at") or started), "started": started, "note": outcome.note,
                "merge": {**outcome.extra["merge"], "runs": 0}, "runner_declared": "ship",
                "ship": event[:300]}
        if row.get("id"):
            wait["mesh_wait_id"] = str(row["id"])
        # never started: the start is set aside (starting -> ready) and parked without a turn (ready -> waiting)
        self.life.to_ready(a, note="merge wait declared by the runner on SHIP")
        self.life.to_waiting(a, wait=wait)
        self.store.mark(self.agent.name, tid, SHIP_MERGE_MARK, signature)
        if mode == "review":
            self.store.mark(self.agent.name, tid, "review_fed", a.id)
            self._review_why.pop(tid, None)
        else:
            # the author's session on this attempt starts on the gate's answer: news, not a restart
            self.store.event(a.id, "informed_start", "runner merge wait on SHIP")
        self.store.event(a.id, "runner_merge_wait", f"{outcome.target} after={head}")
        self.emit("wait", a, event=f"runner merge wait {outcome.target}")
        log.info("%s: #%s SHIP on %s: merge wait %s declared by the runner, no session",
                 self.agent.name, task["id"][:8], head[:12], outcome.target)
        # The first wake check runs now, in this tick: the gate starts at the declaration instead of one
        # tick later (17.11, live: 20 s of 77 s from SHIP to the first gate run). The gate itself runs in
        # its thread; the next regular check comes after wake_poll_seconds, as for any waiting attempt.
        current = self.store.get(a.id)
        if current and current.state == "waiting":
            self._last_wake_check[a.id] = time.monotonic()
            self._guard(current, "wake", self._wake_budgeted)
        return True

    def _ship_order_carry(self, task: dict, own: str) -> list[str] | None:
        """The author's own open ``wait_for on=mr until=merged`` on another GitLab merge request than ``own``
        (the one being merged), as a merge order reference; the runner's merge wait replaces that wait in
        Mesh, so the order it held is carried into the merge wait. [] when there is none; None when Mesh
        cannot say which wait the author holds, or holds one on a merge request it does not name readably
        (the caller then declares nothing). Read from the raw wait row, never from a parse or a default
        baseline of it: a wait without (or with a partial) ``after_sha``/``after_status``, on a merge
        request GitLab does not answer for, is still an order."""
        try:
            wait = self.mesh.active_wait(task["id"], self.agent_id)
        except Exception:                      # noqa: BLE001 - unreadable: never assumed without an order
            return None
        if not isinstance(wait, dict) or not wait.get("id"):
            return []
        if str(wait.get("kind") or "") != "mr" or str(wait.get("until") or "") != "merged":
            return []
        if str(wait.get("provider") or "gitlab") != "gitlab":
            return []                          # a GitHub pull request: not this GitLab's merge order
        project = wait.get("project_path")
        try:
            iid = int(wait.get("mr_iid") or 0)
        except (TypeError, ValueError):
            iid = 0
        if not isinstance(project, str) or not re.fullmatch(r"[\w.-]+(?:/[\w.-]+)+", project) or iid < 1:
            return None                        # a merge wait it cannot name: never dropped as "none"
        target = f"{project}!{iid}"
        return [] if target == own else [f"mr:{target}"]

    def _ship_order_state(self, task: dict, after: list[str]) -> tuple[str, str]:
        """The card's merge order at the verdict (``merge_order``): (state, text). The gate itself checks it
        again before every run; this one only words the declaration and keeps a broken order undeclared."""
        try:
            text = merge_order.description(task)
        except ValueError:                     # a list row without its description: read the card itself
            try:
                fresh = self.mesh.task(task["id"])
                text = merge_order.description(fresh.get("task", fresh) if isinstance(fresh, dict) else {})
            except (MeshError, OSError, ValueError):
                text = ""                      # the gate reads the card again before it runs
        order = merge_order.refs(text, after)
        if not order:
            return merge_order.MET, ""
        return merge_order.evaluate(order, self.mesh, self.gitlab, self.cats)

    def _ship_due_pass(self) -> None:
        """Between the steps of a tick (and between the cards of its long loops): the cards that may have
        come back to this lane with a reviewer's SHIP (``ShipDue``) get the runner's merge wait now. The
        same rule as the work start (``hold_reason`` then ``_ship_merge_wait``), only sooner: before, the
        hand-back waited for the start phase of the next tick, which on a busy lane came minutes later.
        Nothing to do costs one lock; a card the reviewer's turn still holds is looked at again shortly."""
        if self._ship_pass:
            return
        due = self.ship_due.take(self.agent.name)
        if not due:
            return
        self._ship_pass = True
        step = progress.current_step()
        progress.step("ship")
        try:
            for tid in due:
                try:
                    keep = self.merge_enabled and self._ship_due_one(tid)
                except Exception as e:         # never cost the step that called it
                    log.warning("%s: hand-back #%s: %s", self.agent.name, tid[:8], e)
                    keep = False
                if not keep:
                    self.ship_due.drop(self.agent.name, tid)
        finally:
            self._ship_pass = False
            if step:
                progress.step(step)

    def _ship_due_one(self, tid: str) -> bool:
        """One handed-back card; True = look again shortly (the reviewer's turn still holds it)."""
        if self.store.open_for_task(self.agent.name, tid):
            return False                       # an attempt holds the card: its own paths read the verdict
        if self.store.previous_work(self.agent.name, tid, "") is None:
            return False                       # never this lane's work: no verdict of its work to merge
        if self._local_writer(tid):
            return True                        # the reviewer's turn still holds the card's writer slot
        try:
            task = self.mesh.task(tid)
            category = self.cats.category(task)
        except (MeshError, OSError):
            return False                       # the start path reads it again
        if task.get("assignee_id") != self.agent_id or category not in WORKING:
            return False                       # not handed back to this lane (a review stays with the feed)
        if self.hold_reason(task, "work"):
            return False
        if self._ship_merge_wait(task, "work"):
            self._ship_declared.add(tid)
        return False

    def _ship_handed_back(self, a: Attempt) -> None:
        """A review turn let its card go: the authors of the card on this runner look at it at their next
        step (a hand-back with SHIP gets its merge wait then) and a lane asleep between ticks wakes."""
        if a.mode != "review" or not self.lanes:
            return
        here = {ar.agent.name for ar in self.lanes}
        authors = [n for n in self.store.work_agents(a.task_id) if n != self.agent.name and n in here]
        self.ship_due.add(authors, a.task_id, poke=True)

    def _ship_merge_target(self, task: dict, sha: str) -> tuple[str, int, str] | None:
        """(project, iid, full head) of the card's one open, non-draft GitLab merge request whose head the
        verdict names; None when there is none, more than one is open, or anything is unreadable."""
        try:
            links = self.mesh.vcs_links(task["id"])
        except (MeshError, OSError):
            return None
        gl = _GitLabReads(self)
        found = []
        for target in gitlab_mr_targets(links, self.gitlab.base_url):
            try:
                row = gl.get_mr(target)
            except (_GitLabDown, _TargetUnreadable):
                return None
            state = row.get("state") if isinstance(row, dict) else None
            if state not in ("opened", "locked", "merged", "closed"):
                return None
            if state in ("opened", "locked"):
                found.append((target, row))
        if len(found) != 1:
            return None
        target, row = found[0]
        head = str(row.get("sha") or "").lower()
        if (row.get("state") != "opened" or row.get("draft") or row.get("work_in_progress")
                or not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", head) or not head.startswith(sha)):
            return None
        project, _, iid = target.rpartition("!")
        return project, int(iid), head

    def _review_without_verdict(self, attempt_id: str) -> bool:
        """The review attempt ``attempt_id`` is over and decided nothing: its last word was no verdict
        and it ended as a failure (failed, an unknown delivery closed without proof, or a turn without a
        readable outcome). A verdict is a readable outcome other than NEXT that no failure followed: a
        NEXT, then a turn that died, is no review. A live attempt, one whose last outcome decided, or one
        completed for another reason (the card left review, the author's own resend) keeps its feed. A
        readable outcome recorded without its kind (before this rule) counts as a verdict."""
        return self._review_ending(attempt_id) == "none"

    def _review_ending(self, attempt_id: str) -> str:
        """How the review attempt ``attempt_id`` ended: ``none`` (see ``_review_without_verdict``),
        ``verdict`` (it is over and its last readable outcome decided), or '' (live, unknown, not a
        review, or completed for another reason with nothing decided)."""
        a = self.store.get(attempt_id) if attempt_id else None
        if not a or a.mode != "review" or a.state not in (*FINISHED_ATTEMPT, "aborted-notified"):
            return ""
        decided, failed = False, a.state == "failed"
        for _at, kind, detail in self.store.events(a.id):
            if kind == "readable_outcome":
                decided = detail != "next"
            elif kind in REVIEW_NO_VERDICT_EVENTS:
                decided, failed = False, True
        if decided:
            return "verdict"
        return "none" if failed else ""

    def _review_cap_hold(self, task: dict, comments: list[dict], cap: int) -> str:
        """The fed review ended without a verdict: '' feeds it again, else why not.

        ``cap`` review attempts that held a round since the count's floor (UTC midnight, or the last
        reset when later; an attempt the infrastructure stopped before its first round is not counted)
        and the card is not held silently until midnight: it is handed up the chain (lane -> lead ->
        ... -> ops, ``_lead_chain``) with a note on the card and a request card for that lead, and
        waits. Someone else's comment on the card after the hand-up (the lead's word), or an operator's
        ``rearm-review``, starts the count again; a reviewer reassigned by the lead has a count of its
        own. ``review_cap.HANDUPS_PER_LEVEL`` hand-ups in a row without a verdict and the next one goes
        one level up."""
        tid, name = task["id"], self.agent.name
        waiting = review_cap.pending(self.store, name, tid)
        if waiting:
            handed_at = parse_time(waiting.get("at")) or now()
            answer = next((c for c in reversed(foreign_comments(comments, self.agent_id, handed_at))
                           if not automation_comment(c)), None)
            if answer is not None:
                who = (answer.get("author_name") or (answer.get("author") or {}).get("name")
                       or answer.get("author_id") or "someone")
                rec = review_cap.record_reset(
                    self.store, name, tid, by=str(who), source="comment",
                    reason=f"comment {str(answer.get('id') or '')[:8]} after the hand-up to {waiting.get('to') or 'nobody'}")
                log.info("%s: #%s review count reset by %s's comment after the hand-up (reset %s)",
                         name, tid[:8], who, rec["id"][:8])
                waiting = None
        since = review_cap.floor(self.store, name, tid)
        starts = self.store.review_starts_today(name, tid, since=since)
        if starts < cap:
            return ""
        if waiting:
            if waiting.get("to_id") and not waiting.get("request"):
                self._review_cap_request(task, waiting, since)          # the notice did not land: again
            return (f"review: {starts} review attempts ended without a verdict; handed to "
                    f"{waiting.get('to') or 'nobody'}, waits for a comment on the card or rearm-review")
        return self._review_cap_hand_up(task, starts, since)

    def _review_cap_hand_up(self, task: dict, starts: int, since: dt.datetime) -> str:
        tid, name = task["id"], self.agent.name
        prior = review_cap.handup(self.store, name, tid)
        streak = int((prior or {}).get("streak") or 0) + 1
        leads, notes = self._lead_chain(task)
        level = min((streak - 1) // review_cap.HANDUPS_PER_LEVEL, len(leads) - 1) if leads else 0
        target = leads[level] if leads else None
        attempts = "\n".join(self._review_attempt_lines(tid, since))
        heads = self._review_mr_heads(tid)
        floor_text = ("UTC midnight" if since == since.replace(hour=0, minute=0, second=0, microsecond=0)
                      else f"the reset at {since.strftime('%H:%M')} UTC")
        text = (f"⏸ REVIEW CAP: {name} ran {starts} review attempts on this card since {floor_text} and none "
                f"ended with a verdict:\n{attempts}\nMR: {heads}. Reviewer: {name}.\n")
        if target:
            above = f", past {leads[level - 1].get('name')}" if level else ""
            text += (f"Handed to {target.get('name')} (hand-up {streak} in a row without a verdict{above}). "
                     f"The card stays in review with {name}; the next review starts after a comment here from "
                     f"someone other than {name}, or after `mesh-runner rearm-review`. To change the reviewer, "
                     "assign the card to another reviewer.")
        else:
            text += ("No lead to hand it to" + (f" ({'; '.join(notes)})" if notes else "") + ". The next review "
                     f"starts after a comment here from someone other than {name}, after `mesh-runner "
                     "rearm-review`, or tomorrow (UTC).")
        if not self._comment(tid, text, key=f"review-cap|{tid}|{iso(since)}|{streak}"):
            return f"review: {starts} review attempts ended without a verdict; the hand-up note failed, retried"
        rec = {"id": str(uuid.uuid4()), "at": iso(), "streak": streak, "level": level, "attempts": starts,
               "since": iso(since), "to": (target or {}).get("name") or "", "to_id": (target or {}).get("id") or "",
               "request": ""}
        review_cap.record_handup(self.store, name, tid, rec)
        log.info("%s: #%s review cap: %s attempts without a verdict; handed to %s (hand-up %s)",
                 name, tid[:8], starts, rec["to"] or "nobody", streak)
        if target:
            self._review_cap_request(task, rec, since)
        return (f"review: {starts} review attempts ended without a verdict; handed to "
                f"{rec['to'] or 'nobody'}, waits for a comment on the card or rearm-review")

    def _review_cap_request(self, task: dict, rec: dict, since: dt.datetime) -> None:
        """A request card for the lead the review went up to (a runner note does not reach an
        addressee by itself). Found again by its marker before a second create; the record keeps its id."""
        tid, name = task["id"], self.agent.name
        token = f"review-cap-request:{tid}:{rec['id']}"
        marker = f"[runner {token}]"
        try:
            found = None
            for item in self.mesh.find_tasks(task["project_id"], token):
                card = item if marker in (item.get("description") or "") else self.mesh.task(item["id"])
                card = card.get("task", card) if isinstance(card, dict) else {}
                if marker in (card.get("description") or ""):     # a listing may cut the description
                    found = card
                    break
            if found is None:
                todo = next((s["id"] for s in self.mesh.statuses(task["project_id"])
                             if s.get("category") == "todo"), None)
                attempts = "\n".join(self._review_attempt_lines(tid, since))
                fields = {"title": f"[review-cap] #{tid[:8]}: {rec.get('attempts')} review attempts without a verdict",
                          "description": (f"{marker}\nThe review of task #{tid[:8]} «{task.get('title', '')}» ({tid}) "
                                          f"by {name} ended without a verdict {rec.get('attempts')} times since "
                                          f"{rec.get('since')}; the runner holds it instead of starting it again "
                                          f"(hand-up {rec.get('streak')} in a row).\n\n{attempts}\n\n"
                                          f"MR: {self._review_mr_heads(tid)}.\n\nDecide how to unblock it and say so "
                                          f"with a comment ON TASK #{tid[:8]}: that comment lets the next review start "
                                          f"and the count starts again. To change the reviewer, assign #{tid[:8]} to "
                                          "another reviewer. Then move this card to done."),
                          "assignee_id": rec["to_id"], "assignee_type": "agent", "priority": "high",
                          "labels": list(MENTION_LABELS)}
                if todo:
                    fields["status_id"] = todo
                found = self.mesh.create_task(task["project_id"], fields)
            rec = dict(rec, request=str(found.get("id") or ""))
            review_cap.record_handup(self.store, name, tid, rec)
            log.info("%s: #%s review cap: request #%s for %s", name, tid[:8], rec["request"][:8], rec.get("to"))
        except MeshError as e:
            log.warning("%s: #%s review cap: request card for %s failed: %s", name, tid[:8], rec.get("to"), e)

    def _review_attempt_lines(self, tid: str, since: dt.datetime) -> list[str]:
        """One line per review attempt of this agent on the task since ``since``: how it ended."""
        out = []
        for a in self.store.review_attempts_since(self.agent.name, tid, since):
            at = parse_time(a.created_at)
            when = at.strftime("%H:%M") if at else "?"
            note = " ".join((a.note or "").split())[:120]
            if not self.store.held_round(a.id):
                how = "infrastructure, no round held, not counted"
            else:
                how = {"verdict": "verdict", "none": "no verdict"}.get(self._review_ending(a.id), a.state)
            out.append(f"- `{a.id[:8]}` {when} UTC: {how}" + (f" ({note})" if note else ""))
        return out or ["- (none recorded)"]

    def _review_mr_heads(self, tid: str) -> str:
        """The task's open merge requests with their current head ('none linked' / 'unreadable')."""
        try:
            links = self.mesh.vcs_links(tid)
        except MeshError:
            return "unreadable"
        out = []
        for link in links or []:
            if (not isinstance(link, dict) or link.get("status") in ("merged", "closed")
                    or link.get("link_type") not in ("pr", "pull_request", "mr", "merge_request")):
                continue
            m = GITLAB_MR_URL.match(str(link.get("url") or ""))
            ref = f"{m[2]}!{m[3]}" if m else str(link.get("url") or link.get("external_id") or "?")
            head = ""
            if m and self.gitlab is not None:
                try:
                    mr = self.gitlab.get_mr(ref)
                    head = str((mr or {}).get("sha") or "") if isinstance(mr, dict) else ""
                except Exception:              # noqa: BLE001 - the head is a courtesy, not a gate
                    head = ""
            out.append(f"{ref} @ {head[:12]}" if head else f"{ref} (head unread)")
        return ", ".join(out) if out else "none linked"

    def _refeed_max(self) -> dt.timedelta:
        hours = getattr(self.cfg, "review_refeed_hours", 0) or 0
        return dt.timedelta(hours=hours) if hours > 0 else REVIEW_REFEED_MAX

    def _own_wait_pending(self, declared: Outcome | None, worked: dt.datetime) -> bool:
        """The agent still holds a wait on the card in Mesh (pipeline, mr, card, decision or time) and it
        is still within its bound. The caller has already seen ``_review_event`` return nothing, so the
        wait is not over."""
        if not (declared and declared.is_wait):
            return False
        if typed_wait(declared.extra):
            return True                  # only its explicit predicate or a real external event ends it
        if declared.kind == "time":
            return True                  # _review_event wakes the author when the moment passes
        # _review_event cannot see a pipeline/mr that was already final when the wait was declared,
        # nor anything without a GitLab client: those holds end after a day, never stand for ever
        return now() - worked < self._refeed_max()

    def _review_gate_refused(self, task: dict, reason: str) -> None:
        """The start gate refused a review feed (reviewer absence or unavailable QA infrastructure).
        A card whose QA cannot start is not retried every few minutes for ever:
        refusals are timed from the first one; past ``review_gate_hold_minutes`` the card gets one
        notice and is left alone until someone else writes on it (assigning a reviewer does)."""
        minutes = self.cfg.review_gate_hold_minutes
        if minutes <= 0:
            return
        infra = self._qa_infra_refusal(reason)
        if not infra and not re.search(self.cfg.review_gate_hold_pattern, reason):
            # a quota or capacity hold is not "no reviewer can take it" and breaks the streak
            self.store.mark(self.agent.name, task["id"], "review_gate_hold", "")
            return
        retry = self.cfg.review_unstartable_retry_minutes
        held = self._gate_hold.get(task["id"])
        if retry > 0 and held:
            # a no-reviewer gate hold must not outlast the review's own retry moment
            self._gate_hold[task["id"]] = (held[0], min(held[1], time.monotonic() + retry * 60), *held[2:])
        first = self.store.mark(self.agent.name, task["id"], "review_gate_hold")
        last = parse_time(first[1]) if first else None
        since = parse_time(first[0]) if first and first[0] else None
        if since is None or last is None or now() - last > REVIEW_REFUSAL_GAP:
            self.store.mark(self.agent.name, task["id"], "review_gate_hold", iso())
            self.store.mark(self.agent.name, task["id"], "review_gate_hold_n", "1")
            return
        self.store.mark(self.agent.name, task["id"], "review_gate_hold", first[0])     # refreshes the last-refusal time
        n = self.store.mark(self.agent.name, task["id"], "review_gate_hold_n")
        refusals = (int(n[0]) if n and n[0].isdigit() else 1) + 1
        self.store.mark(self.agent.name, task["id"], "review_gate_hold_n", str(refusals))
        today = now().date().isoformat()
        told = self.store.mark(TASK_WIDE, task["id"], "review_unstartable_told")
        if not (told and told[0] == today and refusals >= REVIEW_REFUSALS_AFTER_NOTICE):
            # the card has said its piece today: a comment buys two more refusals, not a whole window
            if now() - since < dt.timedelta(minutes=minutes):
                return
        if self.store.claim(TASK_WIDE, task["id"], "review_unstartable_told", today):
            retry = self.cfg.review_unstartable_retry_minutes
            try:
                explanation = ("QA infrastructure could not verify this review" if infra
                               else "No reviewer could be started for this review")
                action = ("Restore artifact/provenance or routing availability; independence remains required. " if infra
                          else "It needs a reviewer other than its author; ")
                cadence = (f"at most every {int(retry)} min" + ("" if infra else ", and only when the card changed,")
                           if retry > 0 else "only")
                self.mesh.add_comment(task["id"], f"[runner] {explanation} in {int(minutes)} min ({reason[:160]}). "
                                      + action + "The runner tries again " + cadence
                                      + " or as soon as someone comments on the card.",
                                      key=f"review-unstartable|{today}")
            except MeshError as e:
                log.warning("%s: comment on #%s failed: %s", self.agent.name, task["id"][:8], e)
                self.store.mark(TASK_WIDE, task["id"], "review_unstartable_told", "")   # unclaimed
                return                    # no hold without the notice: the next refusal tries again
        self.store.mark(self.agent.name, task["id"], "review_unstartable", reason[:200])
        self.store.mark(self.agent.name, task["id"], "review_unstartable_sig", self._review_state_sig(task))

    @staticmethod
    def _hours_since(since: dt.datetime) -> int:
        return int((now() - since).total_seconds() // 3600)

    def _unreviewed(self, task: dict, since: dt.datetime) -> None:
        self._review_why[task["id"]] = {"event": "", "since": iso(since),
                                        "unreviewed_hours": self._hours_since(since)}

    def _family_hold(self, task: dict) -> str:
        """Epics and parents: an umbrella whose open children all sit parked is not
        fed; a parent is fed again only when a child changed status or someone wrote."""
        if not int(task.get("subtask_count") or 0):
            return ""
        try:
            kids = [k for k in self.mesh.subtasks(task["id"]) if self.cats.category(k) in OPEN_CHILD]
        except MeshError:
            return ""                         # the feeder fails open here too
        if not kids:
            return ""
        if all(k.get("delegation_level") == "supervised" or k.get("human_gate")
               or self.cats.category(k) == "backlog" for k in kids):
            return "umbrella: all open children are parked, gated or in backlog"
        print_ = ",".join(sorted(f"{k['id'][:8]}:{k.get('status_id')}" for k in kids))
        prev = self.store.mark(self.agent.name, task["id"], "children")
        if prev and prev[0] == print_:
            since = parse_time(prev[1])
            if since and not foreign_comment(self._comments(task["id"]), self.agent_id, since):
                return f"parent waits on {len(kids)} open children; none changed since the last feed"
        return ""

    def _with_override_marks(self, adapter, argv: list[str], task_id: str, harness: str) -> list[str]:
        """The task's model/effort override marks applied to ``argv`` exactly as a launch applies them
        (shared by the launch builder and the early launch capture, so both describe one native argv)."""
        model = self.store.mark(self.agent.name, task_id, "model")
        scope = self.store.mark(self.agent.name, task_id, "override_harness")
        # Pre-upgrade Claude overrides can exist on a native Codex lane routed to Claude.
        legacy_claude = bool(model and (model[0] in ("opus", "sonnet", "haiku")
                                       or model[0].startswith("claude-")))
        override_harness = scope[0] if scope and scope[0] else ("claude" if legacy_claude else self.agent.harness)
        if model and model[0] and harness == override_harness:
            argv = adapter.with_model(argv, model[0])
        effort = self.store.mark(self.agent.name, task_id, "effort")
        if effort and effort[0] and harness == override_harness:
            argv = adapter.with_effort(argv, effort[0])
        elif harness == self.agent.harness and effort_policy.configured(self.agent.default_effort,
                                                                        self.agent.escalate_effort):
            # the lane's two-step policy, decided once per launch in _spawn (no Mesh read here: the
            # launch capture shares this function); the lane's own harness only, an alt route keeps its args
            mark = self.store.mark(self.agent.name, task_id, effort_policy.MARK)
            chosen, _ = effort_policy.parse_mark(mark[0] if mark else "")
            if chosen:
                argv = adapter.with_effort(argv, chosen)
        return argv

    def _effort_choice(self, a: Attempt, comments: list[dict]) -> "effort_policy.Choice | None":
        """The lane's effort for the turn about to launch (None: no policy configured, nothing changes).
        Written as a card mark the argv builders read. A fact that cannot be read counts as absent: the
        turn runs its base level, never held."""
        base, up = self.agent.default_effort, self.agent.escalate_effort
        if not effort_policy.configured(base, up):
            return None
        fired = ""
        if up:
            try:
                fired = self._effort_trigger(a, comments)
            except Exception as e:              # noqa: BLE001 - a fact we cannot read never blocks a launch
                log.warning("%s: #%s effort trigger unreadable (%s); base level", self.agent.name, a.task8,
                            type(e).__name__)
        choice = effort_policy.choose(base, up, fired)
        self.store.mark(self.agent.name, a.task_id, effort_policy.MARK, choice.mark())
        return choice

    def _effort_trigger(self, a: Attempt, comments: list[dict]) -> str:
        verdict = self._card_verdict(comments)
        if verdict == "DO-NOT-SHIP":
            return effort_policy.trigger(verdict=verdict)
        delivered = self.store.task_marks(self.agent.name, a.task_id, "ci_delivery:")
        ci_failures = effort_policy.failed_pipelines(delivered.values())
        failed = sum(1 for x in self.store.on_task(a.task_id)
                     if x.id != a.id and x.agent == self.agent.name and x.state == "failed" and x.turns >= 1
                     and effort_policy.work_failure(x.note))
        labels = []
        if not (ci_failures >= effort_policy.CI_FAILURES_TO_ESCALATE or failed):
            labels = (self._task(a.task_id) or {}).get("labels") or []
        return effort_policy.trigger(verdict=verdict, ci_failures=ci_failures, failed_attempts=failed,
                                     labels=labels)

    def _card_verdict(self, comments: list[dict]) -> str:
        """The newest review verdict on the card ('SHIP', 'DO-NOT-SHIP' or ''), read as the review gate
        reads one: another author's verdict line, the lane's own only as a plain verdict line, never a
        request that lists both verdicts. No commit is required: a rejection of any head is current
        until a newer verdict outranks it."""
        theirs, mine = self._verdict_re(), self._verdict_re(own=True)
        for c in reversed(comments):
            body = c.get("body") or ""
            if body.startswith("[runner"):
                continue
            author = c.get("author_id") or (c.get("author") or {}).get("id")
            pattern = mine if author == self.agent_id else theirs
            if pattern is None:
                continue
            found = [m.groupdict().get("verdict") or "" for m in pattern.finditer(body)
                     if not ENUMERATED_VERDICTS.search(verdict_line(body, m)[0])]
            if found:
                return found[-1]
        return ""

    def _effort_record(self, a: Attempt, choice: "effort_policy.Choice", log_path: Path,
                       native_argv: list[str]) -> None:
        """One record per launched turn: the attempt's store event and a runner.log line naming the turn
        log, so the collector can join it. The level is read back from the turn's real command line."""
        try:
            from .execution_observations import launch_route
            launched = launch_route(a.harness, list(native_argv)).effort or ""
            args_effort = launch_route(self.agent.harness, list(self.agent.args)).effort or ""
            label = self.store.mark(self.agent.name, a.task_id, "effort")
            m = re.search(r"\.turn(\d+)\.", log_path.name)
            detail = choice.detail(int(m.group(1)) if m else a.turns + 1, launched, args_effort,
                                   label[0] if label else "")
            self.store.event(a.id, effort_policy.EVENT, detail)
            log.info("%s: #%s effort %s log=%s", self.agent.name, a.task8, detail, log_path.name)
        except Exception as e:                  # noqa: BLE001 - telemetry never touches the attempt
            log.debug("%s: effort record skipped: %s", self.agent.name, type(e).__name__)

    def _launch_read_only(self, a: Attempt | None) -> bool:
        """True when the launch of ``a`` is a sandboxed metadata-receipt turn (same rule as _spawn)."""
        if a is None:
            return False
        scope = self.store.mark(self.agent.name, a.task_id, RECEIPT_KEY)
        if (a.workspaces or not metadata_receipt(scope[0] if scope else None, a.id)
                or self.pool.leased_to(a.id)):
            return False
        try:
            return bool(read_only(self._task(a.task_id)))
        except MeshError:
            return True

    def _quota_admission_required(self, a: Attempt | None) -> bool:
        if a is None:
            return False
        mark = self.store.mark(self.agent.name, a.task_id, "quota_admission_required")
        return bool(mark and mark[0] == a.id)

    def _hook_env(self, task_id: str, mode: str, phase: str, attempt: Attempt | None = None,
                  gate: dict | None = None) -> dict:
        """Hooks get the allowlisted environment (no runner or lane secrets), what the
        task and turn are, the Mesh checkout (writer identity) once there is one, and
        everything the gate said so far as MESH_RUNNER_GATE_<KEY>."""
        env = {k: v for k, v in os.environ.items() if k in ENV_PASSTHROUGH or k.startswith("LC_")}
        env.update(MESH_RUNNER_AGENT=self.agent.name, MESH_RUNNER_AGENT_ID=self.agent_id,
                   MESH_RUNNER_TASK=task_id, MESH_RUNNER_MODE=mode, MESH_RUNNER_PHASE=phase,
                   MESH_RUNNER_HARNESS=attempt.harness if attempt else self.agent.harness,
                   MESH_RUNNER_ATTEMPT=attempt.id if attempt else "")
        if mode == source_review.MODE:
            unit = source_review.unit_for(self, task_id, attempt)
            if unit:
                env["MESH_RUNNER_SOURCE_REVIEW"] = json.dumps(unit, sort_keys=True)
        if phase in ("reserve", "admit") and self._quota_admission_required(attempt):
            env["MESH_RUNNER_REQUIRE_ACCOUNT_CAPACITY"] = "1"
        if phase in ("reserve", "admit") and task_id in self._launch_obs:
            env.update(self._launch_obs[task_id][2].gate_env())      # opaque evidence, never a grant
        co = (attempt.checkout if attempt else None) or {}
        if co.get("request_id"):
            env.update(MESH_RUNNER_CHECKOUT_REQUEST=str(co["request_id"]),
                       MESH_RUNNER_CHECKOUT_GENERATION=str(co.get("generation") or ""),
                       MESH_RUNNER_CHECKOUT_SESSION=str(co.get("session_id") or ""))
        for k, v in (gate or {}).items():
            env[f"MESH_RUNNER_GATE_{k}"] = v
        return env

    LAUNCH_OBS_TTL = 60.0

    def _probe_adapter(self, harness: str):
        """The Codex adapter a probe applies to: headless, or interactive wrapping Codex (None: other harness)."""
        adapter = self.adapter_for(harness)
        if not self.agent.launch_probe_command:
            return None
        if isinstance(adapter, interactive.InteractiveAdapter):
            return adapter if isinstance(adapter.base, CodexAdapter) else None
        return adapter if isinstance(adapter, CodexAdapter) else None

    def _capture_launch(self, task_id: str, attempt: Attempt | None) -> launch_probe.Observation | None:
        """Early read-only observation of the real candidate launch, after env_command and route
        selection. Once per candidate (reserve and admit share it); a changed route/profile/argv/
        binary/config recaptures. Evidence only: it never grants capacity."""
        try:
            env = self._fresh_env(task_id, reason="probe")
            harness = self._routed_harness
            adapter = self._probe_adapter(harness)
            if adapter is None:
                self._launch_obs.pop(task_id, None)
                return None
            sid = attempt.session_id if attempt else ""
            use_resume = bool(attempt and sid and attempt.harness == harness)
            argv = (adapter.resume_argv if use_resume else adapter.start_argv)(
                sid, self.agent.profile_dir, [Path(p) for p in (attempt.workspaces if attempt else [])])
            if isinstance(adapter, interactive.InteractiveAdapter):
                argv = self._with_override_marks(adapter, argv, task_id, harness)
                if self._launch_read_only(attempt):
                    argv = adapter.with_read_only(argv)     # the launch sandboxes it the same way
                argv = interactive.native_tail(argv)
            context = launch_probe.build_context(argv, env, self.agent.profile_dir)
            key = launch_probe.fingerprint(context)
        except (ValueError, OSError, RuntimeError, subprocess.SubprocessError, chat_diag.EnvDenied) as exc:
            log.warning("%s: #%s launch candidate unavailable: %s", self.agent.name, task_id[:8], type(exc).__name__)
            obs = launch_probe.unknown(launch_probe.LOCAL["invalid"])
            self._launch_obs[task_id] = ("", time.monotonic(), obs)
            return obs
        cached = self._launch_obs.get(task_id)
        if cached and cached[0] == key and time.monotonic() - cached[1] < self.LAUNCH_OBS_TTL:
            return cached[2]
        obs = launch_probe.observe(launch_probe.helper_command(self.agent.launch_probe_command,
                                                            self.agent.launch_probe_version), context,
                                   version=self.agent.launch_probe_version)
        self._launch_obs[task_id] = (key, time.monotonic(), obs)
        return obs

    def _launch_hold_reason(self, obs: launch_probe.Observation) -> str:
        if obs.status == "quota_blocked":
            return f"account capacity: launch observation quota_blocked ({obs.reason})"
        return f"account capacity: launch observation unproven ({obs.reason})"

    def _run_hook(self, argv: list[str], env: dict, timeout: int) -> tuple[int, str, str]:
        """(rc, stdout, stderr); rc -1 = could not run. Own process group, killed whole
        on timeout; no stdin."""
        try:
            proc = subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                    stderr=subprocess.PIPE, text=True, env=env, start_new_session=True)
        except (OSError, ValueError) as e:
            return -1, "", f"{type(e).__name__}: {e}"
        try:
            # in slices: a gate that takes minutes must not freeze the lane's status row meanwhile
            out, err = progress.communicate(proc, None, timeout)
        except subprocess.TimeoutExpired:
            interrupt_group(proc.pid, signal.SIGKILL)
            try:
                proc.communicate(timeout=5)
            except subprocess.TimeoutExpired:      # a descendant that left the group holds the pipe
                pass
            return -1, "", "timed out"
        return proc.returncode, out, err

    @staticmethod
    def _kv(text: str) -> dict:
        out = {}
        for line in text.splitlines():
            line = line.strip()
            if "=" in line and not line.startswith("#"):
                k, v = line.split("=", 1)
                if re.fullmatch(r"[A-Z][A-Z0-9_]{0,40}", k.strip()):
                    out[k.strip()] = v.strip()
        return out

    @staticmethod
    def _neurohub_reservation(a: Attempt, gate: dict) -> tuple | None:
        """Bind an admitted server reservation to its paid profile and current writer."""
        co = a.checkout or {}
        profile = gate.get("RES_PROFILE")
        reservation = gate.get("RES_ID")
        generation = co.get("generation")
        route_generation = neurohub.route_generation({
            neurohub.ROUTE_GENERATION_VAR: gate.get("RES_TASK_ROUTE_GENERATION"),
        })
        if (profile not in neurohub.PROFILE_REFS or not route_generation
                or gate.get("RES_TASK_ROUTE") != profile or gate.get("RES_BACKEND") != "server"
                or not isinstance(reservation, str) or not reservation
                or gate.get("RES_ADMITTED") != "1" or gate.get("RES_CONSUMED") != "1"
                or type(generation) is not int or generation < 1 or gate.get("RES_GENERATION") != str(generation)
                or not co.get("request_id") or not co.get("session_id")):
            return None
        return (a.id, a.turns + 1, generation, co["request_id"], co["session_id"], reservation, profile, route_generation)

    def _gate(self, phase: str, task_id: str, mode: str, attempt: Attempt | None = None,
              gate: dict | None = None, *, require_capacity: bool = False) -> tuple[str, dict]:
        """One phase of the operator's start gate: `reserve` (before a session starts or
        resumes), `admit` (the Mesh checkout is held: the writer is known), `renew`
        (heartbeat of a running turn), `transport` (chat-only, no reservation). ('', merged outputs) = go; (reason, gate) = hold."""
        gate = dict(gate or {})
        gate.pop(OVERFLOW_KEY, None)               # only this run's own output may ask for overflow
        if phase == "admit" and attempt is not None:
            self._neurohub_admits.pop(attempt.id, None)
        if phase != "transport":
            self._gate_task_only = False
        from . import access_recovery
        if phase in ("reserve", "admit") and access_recovery.held(self.store, self.agent.name, task_id):
            self._gate_task_only = True
            return access_recovery.REASON, gate
        quota_required = phase in ("reserve", "admit") and (require_capacity or self._quota_admission_required(attempt))
        if not self.agent.start_gate_command:
            return ("account capacity admission requires a capable start gate", gate) if quota_required else ("", gate)
        if phase in ("reserve", "admit") and self.agent.launch_probe_command:
            obs = self._capture_launch(task_id, attempt)
            if quota_required and obs is not None and not obs.available:
                # bounded local cadence (the caller's resume/start hold); never a task WAIT or lane park
                return self._launch_hold_reason(obs), gate
        if phase == "reserve":
            self._route_event()
        if phase == "reserve" and self._agent_gate_hold:
            reason, until, source = self._agent_gate_hold
            if source in self._gate_hold and time.monotonic() < until:
                self._note_route_hold(reason)
                return reason, gate
        hook_env = self._hook_env(task_id, mode, phase, attempt, gate)
        if quota_required:
            hook_env["MESH_RUNNER_REQUIRE_ACCOUNT_CAPACITY"] = "1"
        implementation = self._gate_implementation() if phase in ("reserve", "admit") else None
        rc, out, err = self._run_hook(self.agent.start_gate_command,
                                      hook_env, timeout=15 if phase == "transport" else 120)
        if phase in ("reserve", "admit"):
            self._gate_implementations.pop(task_id, None)
            if rc != 0 and implementation is not None:
                self._gate_implementations[task_id] = implementation
        if rc == 0:
            fresh = self._kv(out)
            gate.update(fresh)
            if quota_required and fresh.get("ACCOUNT_CAPACITY_READY") != "1":
                return "account capacity admission was not confirmed by the start gate", gate
            if phase == "admit":
                self._clear_agent_gate_hold()
                if (attempt is not None and fresh.get("RES_CONSUMED") == "1"
                        and fresh.get("RES_ADMITTED") == "1" and fresh.get("RES_GENERATION")):
                    if receipt := self._neurohub_reservation(attempt, gate):
                        self._neurohub_admits[attempt.id] = receipt
            if phase in ("reserve", "admit"):
                self._route_hold_seen = None
            return "", gate
        if phase != "transport":
            self._gate_task_only = rc == GATE_HOLD_TASK
        if rc in (GATE_HOLD, GATE_HOLD_TASK):
            if rc == GATE_HOLD_TASK and phase in ("reserve", "admit"):
                access_recovery.remember(self, task_id, mode, self._kv(out).get("ACCESS_HOLD", ""))
            reason = gate_hold_reason(out)
            gate.update(self._kv(out))
            if phase in ("reserve", "admit"):
                self._note_route_hold(reason)
            if writer_hold(reason) and phase != "transport":
                # another lane still writes this card: hold the card, never the lane's other starts
                self._gate_task_only = True
                return reason, gate
            if rc == GATE_HOLD and phase in ("reserve", "admit") and not quota_required:
                key = ("agent", reason)
                failures = min(self._gate_failures.get(key, 0) + 1, 4)
                self._gate_failures = {key: failures}
                until = time.monotonic() + min(GATE_HOLD_SECONDS * 2 ** (failures - 1), TASK_HOLD_SECONDS)
                self._agent_gate_hold = (reason, until, task_id)
                self._gate_hold[task_id] = (reason, until)
                self._hold_route = self._routed_harness
            return reason, gate
        log.warning("%s: start gate %s #%s rc=%s: %s", self.agent.name, phase, task_id[:8], rc,
                    (err or out).strip()[:200])
        return f"start gate failed ({phase}, rc {rc})", gate

    def _note_route_hold(self, reason: str, at: dt.datetime | None = None) -> bool:
        """One operator alert when the runtime route has held this lane with the same reason for
        ROUTE_HOLD_ALERT_SECONDS, never repeated within the episode. The episode begins at the first hold with that reason and ends when
        a start gate passes, the route gives another reason or the gate holds for a reason that is not
        the route's. True when this call signalled."""
        if not (reason.startswith("route:") or reason == GATE_PUBLIC_REASONS["profile"]):
            self._route_hold_seen = None
            return False
        at = at or now()
        seen = self._route_hold_seen
        if seen is None or seen[0] != reason:
            self._route_hold_seen = (reason, at)
            return False
        if (at - seen[1]).total_seconds() < ROUTE_HOLD_ALERT_SECONDS:
            return False
        since = iso(seen[1])
        minutes = int((at - seen[1]).total_seconds() // 60)
        text = (f"[mesh-runner] Lane {self.agent.name} has been held by its runtime route for {minutes} min "
                f"with one reason: {reason[:200]}. It starts no work until the route changes. "
                f"Held since {since}.")
        return operator_alert.signal(self.store, "route_hold:" + self.agent.name, since, text, self.emit,
                                     now=at, repeat_hours=math.inf, incident="route_hold",
                                     lane=self.agent.name, reason=reason[:300])

    def _turn_end(self, task_id: str, mode: str, attempt: Attempt | None, gate: dict, outcome: str, *, require_confirmation: bool = False) -> bool:
        """Tell the operator's hook a turn is over (release what the gate reserved)."""
        if not gate:
            return True
        if not self.agent.turn_end_command:
            return False
        env = self._hook_env(task_id, mode, "end", attempt, gate)
        env["MESH_RUNNER_OUTCOME"] = outcome
        rc, out, err = self._run_hook(self.agent.turn_end_command, env, timeout=60)
        # a reservation is released only when the hook confirms it; until then it stays pending
        confirmed = rc == 0 and (not require_confirmation or self._kv(out).get("RELEASE_CONFIRMED") == "1")
        if (confirmed and outcome in CAPACITY_RELEASING_OUTCOMES and self._agent_gate_hold
                and self._agent_gate_hold[0] == GATE_PUBLIC_REASONS["capacity"]):
            # A local writer released real capacity: ask the gate again, never
            # treat the event itself as authorization to start another writer.
            self._clear_agent_gate_hold()
        if rc != 0:
            log.warning("%s: turn-end hook #%s rc=%s: %s", self.agent.name, task_id[:8], rc,
                        (err or out).strip()[:200])
        return confirmed

    def _remember_gate(self, a: Attempt, gate: dict) -> None:
        stale = self.store.mark(self.agent.name, a.task_id, "gate")
        if stale and stale[0]:
            self._release_gate(a, "superseded")      # never overwrite a live reservation
        if gate:
            self.store.mark(self.agent.name, a.task_id, "gate", json.dumps(gate))

    def _gate_of(self, a: Attempt) -> dict:
        got = self.store.mark(self.agent.name, a.task_id, "gate")
        try:
            return json.loads(got[0]) if got and got[0] else {}
        except ValueError:
            return {}

    def _log_hold(self, kind: str, task8: str, reason: str, episode: str = "") -> None:
        """Log a hold once per episode (re-logged every HOLD_RELOG_SECONDS), not on every
        GATE_HOLD_SECONDS re-check: a card held for an hour is one event, not thirty. An episode
        ends when the task gets past the check that held it (`_clear_hold_log`), so the next
        hold of the same task logs at once, even with the same reason."""
        key = (task8, episode or kind)
        now = time.monotonic()
        last_reason, last_at = self._hold_log_at.get(key, ("", -HOLD_RELOG_SECONDS))
        # a changed reason logs at once, also a return to an earlier one (A -> B -> A)
        if reason == last_reason and now - last_at < HOLD_RELOG_SECONDS:
            return
        self._hold_log_at[key] = (reason, now)
        for k in [k for k, (_, t) in self._hold_log_at.items() if now - t > 2 * HOLD_RELOG_SECONDS]:
            del self._hold_log_at[k]
        log.info("%s: #%s %s held: %s", self.agent.name, task8, kind, reason)

    def _clear_hold_log(self, task8: str, *episodes: str) -> None:
        """The task got past a hold check: forget that hold's log entries (all of the task's
        when no episode is named), so a later hold of the same task is a new episode."""
        for k in [k for k in self._hold_log_at if k[0] == task8 and (not episodes or k[1] in episodes)]:
            del self._hold_log_at[k]

    def _release_gate(self, a: Attempt, outcome: str) -> None:
        """Release what the gate holds for this task, once. An admitted reservation
        (``RES_ADMITTED=1``) is first written to ``gate_release_pending`` and only then taken off
        the ``gate`` mark, so a crash while the end hook runs leaves it recorded; the pending entry
        goes once the hook confirms the release (``RELEASE_CONFIRMED=1``). Non-admitted intents
        (``RES_ADMITTED != "1"``) run the end hook once best-effort without arming
        ``gate_release_pending``."""
        gate = self._gate_of(a)
        if not gate:
            if outcome == "turn-end":
                self._ship_handed_back(a)      # no writer slot was held: the card is free now
            return
        res = str(gate.get("RES_ID") or "")
        need_confirm = _requires_release_confirmation(gate)
        if need_confirm:
            first = now()
            self._put_pending(a.task_id, {
                "gate": gate, "mode": a.mode, "attempt": a.id, "outcome": outcome, "tries": 0,
                "first_at": iso(first), "next_at": iso(first + dt.timedelta(seconds=RELEASE_RETRY_SECONDS[0]))})
        self.store.mark(self.agent.name, a.task_id, "gate", "")
        confirmed = self._turn_end(a.task_id, a.mode, a, gate, outcome, require_confirmation=need_confirm)
        if need_confirm and confirmed:
            self._drop_pending(a.task_id, res)
        if not need_confirm or confirmed:
            if outcome == "turn-end":
                self._ship_handed_back(a)      # the writer slot is free: the author may take the card now
            return                             # (non-admitted intent or no res: nothing was admitted on the server)
        self.store.event(a.id, GATE_RELEASE_PENDING, outcome)
        log.warning("%s: #%s gate release unconfirmed (%s); reservation kept, retrying",
                    self.agent.name, a.task8, outcome)

    def _pending_releases(self, task_id: str, agent: str | None = None) -> list[dict]:
        """The unconfirmed gate releases of a card, one entry per server reservation."""
        row = self.store.mark(agent or self.agent.name, task_id, GATE_RELEASE_PENDING)
        try:
            items = json.loads(row[0]) if row and row[0] else []
        except ValueError:
            return []
        return [x for x in (items if isinstance(items, list) else [])
                if isinstance(x, dict) and isinstance(x.get("gate"), dict) and x["gate"].get("RES_ID")]

    def _save_pending(self, task_id: str, items: list[dict]) -> None:
        self.store.mark(self.agent.name, task_id, GATE_RELEASE_PENDING, json.dumps(items) if items else "")

    def _put_pending(self, task_id: str, entry: dict) -> None:
        res = entry["gate"]["RES_ID"]
        items = [x for x in self._pending_releases(task_id) if x["gate"]["RES_ID"] != res]
        self._save_pending(task_id, items + [entry])

    def _drop_pending(self, task_id: str, res: str) -> None:
        self._save_pending(task_id, [x for x in self._pending_releases(task_id) if x["gate"]["RES_ID"] != res])

    def _escalate_gate_release(self, task_id: str, pend: dict, tries: int, at: dt.datetime) -> None:
        res_id = str((pend.get("gate") or {}).get("RES_ID") or "")
        since = str(pend.get("first_at") or iso(at))
        text = (f"[mesh-runner] Lane {self.agent.name} failed to confirm gate release for #{task_id[:8]} "
                f"(res={res_id[:12] or '?'}, outcome={pend.get('outcome') or 'turn-end'}) after {tries} tries "
                f"since {since}. Retries stopped; card held locally to prevent checkout_generation spin.")
        operator_alert.signal(
            self.store, f"gate_release:{self.agent.name}:{task_id[:8]}", since, text, self.emit,
            now=at, repeat_hours=math.inf, incident="gate_release_exhausted", lane=self.agent.name,
            task_id=task_id, reservation_id=res_id, tries=tries)

    def _mark_gate_release_escalated(self, task_id: str, pend: dict, tries: int, at: dt.datetime) -> dict:
        gate = pend["gate"]
        update = dict(pend, tries=tries, escalated=True, escalated_at=iso(at))
        attempt_id = pend.get("attempt") or ""
        if attempt_id and self.store.get(attempt_id) is not None:
            self.store.event(attempt_id, "gate_release_escalated",
                             f"tries={tries} res={gate.get('RES_ID')}")
        self._escalate_gate_release(task_id, update, tries, at)
        return update

    def retry_gate_releases(self) -> None:
        """Each tick: resend unconfirmed admitted gate releases on their backoff, bounded by
        ``GATE_RELEASE_MAX_RETRIES``. Non-admitted intents are cleaned up and dropped; once a
        release hits the retry cap it escalates once via ``operator_alert`` and stops retrying
        while keeping the local writer hold so ``checkout_generation`` cannot spin."""
        for task_id in list(self.store.marked(self.agent.name, GATE_RELEASE_PENDING)):
            items = self._pending_releases(task_id)
            kept = []
            for pend in items:
                gate = pend["gate"]
                if not _requires_release_confirmation(gate):
                    try:
                        attempt = self.store.get(pend.get("attempt") or "")
                        self._turn_end(task_id, pend.get("mode") or "work", attempt, gate,
                                       pend.get("outcome") or "turn-end", require_confirmation=False)
                    except Exception as e:
                        log.warning("%s: non-admitted gate cleanup #%s: %s",
                                    self.agent.name, task_id[:8], type(e).__name__)
                    log.info("%s: #%s dropped non-admitted intent from gate_release_pending",
                             self.agent.name, task_id[:8])
                    continue
                if pend.get("escalated"):
                    kept.append(pend)
                    continue
                existing_tries = int(pend.get("tries") or 0)
                if existing_tries >= GATE_RELEASE_MAX_RETRIES:
                    kept.append(self._mark_gate_release_escalated(task_id, pend, existing_tries, now()))
                    continue
                due = parse_time(pend.get("next_at"))
                if due is not None and now() < due:
                    kept.append(pend)
                    continue
                try:
                    attempt = self.store.get(pend.get("attempt") or "")
                    if self._turn_end(task_id, pend.get("mode") or "work", attempt, gate,
                                      pend.get("outcome") or "turn-end", require_confirmation=True):
                        log.info("%s: #%s gate release confirmed on retry %d", self.agent.name, task_id[:8],
                                 existing_tries + 1)
                        if attempt is not None and (pend.get("outcome") or "turn-end") == "turn-end":
                            self._ship_handed_back(attempt)
                        continue
                except Exception as e:                   # never cost the rest of the tick
                    log.warning("%s: gate release retry #%s: %s", self.agent.name, task_id[:8], type(e).__name__)
                at = now()
                tries = existing_tries + 1
                if tries >= GATE_RELEASE_MAX_RETRIES:
                    kept.append(self._mark_gate_release_escalated(task_id, pend, tries, at))
                    continue
                step = RELEASE_RETRY_SECONDS[min(tries, len(RELEASE_RETRY_SECONDS) - 1)]
                update = dict(pend, tries=tries, next_at=iso(at + dt.timedelta(seconds=step)))
                kept.append(update)
            self._save_pending(task_id, kept)    # a lane's marks are written by its own thread only

    def release_stale_gates(self) -> None:
        """Each tick, before this lane resumes or starts anything (so no start of it is in flight):
        give back a gate reservation still held by an attempt that has no turn, ready or waiting
        with no process. Every end of a turn releases its gate; one that did not (turns that
        ended unsent before that path released) left a consumed server slot behind. Such slots
        filled the lane's identity cap, and the lane-wide capacity hold then kept the holders' own
        resumes, whose admit would have released them, from asking the gate again. Released through
        ``_release_gate``: an unconfirmed release stays pending and is retried."""
        for task_id in list(self.store.marked(self.agent.name, "gate")):
            a = self.store.open_for_task(self.agent.name, task_id)
            if a is None or a.state not in ("ready", "waiting"):
                continue
            if a.pid and interactive.pid_alive(a.pid):
                continue                       # a process is there: not proven turnless, keep it
            log.info("%s: #%s %s attempt without a process held a gate reservation; releasing it",
                     self.agent.name, a.task8, a.state)
            self._release_gate(a, "stale-gate")

    def _local_writer(self, task_id: str) -> str:
        """The writer hold of a card another lane of this runner still holds: a gate reservation of a
        running turn or one whose release is pending. The server admits one writer per card, so a
        start now would create an attempt only to have admit refuse it (``task_writer_active``).
        Held before any attempt, checkout or lease; lifted by the holder's own release."""
        for agent in sorted(self.store.mark_holders(task_id, GATE_RELEASE_PENDING)):
            pending_items = self._pending_releases(task_id, agent)
            if pending_items:
                # this lane's own unconfirmed release too: a new reservation waits until it is settled
                state = ("release escalated" if any(x.get("escalated") for x in pending_items)
                         else "release pending")
                return f"{GATE_PUBLIC_REASONS['writer']} (holder={agent}, state={state}, local)"
        for agent, raw in sorted(self.store.mark_holders(task_id, "gate").items()):
            if agent == self.agent.name:
                continue
            try:
                gate = json.loads(raw)
            except ValueError:
                continue
            if not isinstance(gate, dict) or not gate.get("RES_ID"):
                continue                         # nothing reserved on the server: no writer to wait for
            if not any(x.task_id == task_id for x in self.store.by_state(agent, ACTIVE)):
                continue                         # a stale mark without a live turn holds nothing locally
            return f"{GATE_PUBLIC_REASONS['writer']} (holder={agent}, state=running, local)"
        return ""

    def _renew_gate(self, a: Attempt) -> None:
        gate = self._gate_of(a)
        if gate:
            _, merged = self._gate("renew", a.task_id, a.mode, a, gate)
            if merged != gate:
                self.store.mark(self.agent.name, a.task_id, "gate", json.dumps(merged))

    def _clear_agent_gate_hold(self) -> None:
        if self._agent_gate_hold:
            self._gate_hold.pop(self._agent_gate_hold[2], None)
            self._gate_implementations.pop(self._agent_gate_hold[2], None)
        self._agent_gate_hold = None
        self._gate_failures.clear()

    def _lift_overflow_hold(self, task_id: str) -> None:
        """The slot refusal that asked for overflow held this card (and, without account capacity,
        the lane): the overflow feed that follows at once asks the gate anew."""
        self._gate_hold.pop(task_id, None)
        self._gate_implementations.pop(task_id, None)
        if self._agent_gate_hold and self._agent_gate_hold[2] == task_id:
            self._clear_agent_gate_hold()

    def invalidate_capacity_holds(self, why: str) -> bool:
        """A confirmed change of pool state or runtime route makes a cached capacity/profile
        refusal stale. Lift only those holds (lane hold, per-task cached refusals and the READY
        delay that came from them) so the next ordinary cycle asks the full gate once more.
        Human, auth, ownership and task-only holds stay; a new refusal starts a fresh backoff."""
        lifted = False
        held = self._agent_gate_hold
        if held and held[0] in CAPACITY_CLASS_REASONS:
            self._clear_agent_gate_hold()
            lifted = True
        for tid in [t for t, h in self._gate_hold.items() if h and h[0] in CAPACITY_CLASS_REASONS]:
            self._gate_hold.pop(tid, None)
            lifted = True
        for aid in list(self._capacity_resume):
            self._capacity_resume.discard(aid)
            if self._resume_hold.pop(aid, None) is not None:
                lifted = True
            self._resume_hold_reason.pop(aid, None)
            self._limit_hold_tasks.pop(aid, None)
        # every persisted provider-limit hold of the lane, also one a restarted runner has not read back
        # yet: the change makes it stale, a later restart must not restore it
        for tid in self.store.marked(self.agent.name, "limit_hold_until"):
            self.store.mark(self.agent.name, tid, "limit_hold_until", "")
            lifted = True
        self._hold_route = None
        if lifted:
            log.info("%s: capacity hold lifted (%s); the next cycle re-checks the gate", self.agent.name, why)
        return lifted

    def _route_event(self) -> None:
        """The runtime route changed since the lane hold was taken (provider fallback)."""
        if self._agent_gate_hold and self._hold_route is not None and self._hold_route != self._routed_harness:
            self.invalidate_capacity_holds("route changed")

    def _gate_implementation(self) -> str | None:
        """Fingerprint the operator-declared installed hook and helpers; unreadable is no event.

        Sample before execution: a concurrent install must not label an old verdict with new bytes.
        No import inference, source-repository revision or mtime stands in for the consumed files.
        """
        paths = self.agent.start_gate_implementation_files
        if not paths:
            return None
        digest = hashlib.sha256(json.dumps(self.agent.start_gate_command).encode())
        try:
            for path in paths:
                file_hash = hashlib.sha256()
                with Path(path).open("rb") as stream:
                    while chunk := stream.read(65536):
                        file_hash.update(chunk)
                digest.update(json.dumps([str(path), file_hash.hexdigest()]).encode())
        except (OSError, ValueError):
            return None
        return digest.hexdigest()

    def _gate_event(self, task: dict) -> None:
        """Task, declared wake or installed implementation changes recheck the full gate."""
        held = self._gate_hold.get(task["id"])
        if not held:
            return
        previous = self._gate_implementations.get(task["id"])
        current = self._gate_implementation() if previous is not None else None
        changed = current is not None and current != previous
        woke = len(held) >= 4 and bool(held[3]) and read_hold_wake(held[3][0]) not in (None, held[3][1])
        if woke:
            log.info("%s: #%s start hold lifted: its wake file changed", self.agent.name, task["id"][:8])
        if changed:
            log.info("%s: #%s start hold stale: installed gate implementation changed; rechecking",
                     self.agent.name, task["id"][:8])
        if changed or woke or (len(held) >= 3 and held[2] != (task.get("updated_at") or "")):
            self._gate_hold.pop(task["id"], None)
            self._gate_implementations.pop(task["id"], None)
            if self._agent_gate_hold and self._agent_gate_hold[2] == task["id"]:
                self._clear_agent_gate_hold()

    def hold_reason(self, task: dict, mode: str, log_change: bool = True) -> str:
        """Every reason not to start this task now ('' = start). Shared by the
        loop and by `plan`, so the dry run says exactly what the loop does. A new
        reason is logged once (gate holds log themselves), so audits see why a task
        sits: dependencies, a park, an umbrella, a review cooldown."""
        reason = self._hold_reason(task, mode, reconcile=log_change)
        if log_change and not reason and mode == "review" and self._ship_merge_wait(task):
            reason = SHIP_MERGE_DECLARED          # the card now has a waiting attempt: not a start
        if log_change:
            tid = task["id"]
            if not reason:
                self._hold_logged.pop(tid, None)
            elif self._hold_logged.get(tid) != reason:
                self._hold_logged[tid] = reason
                if not reason.startswith("gate: "):
                    log.info("%s: #%s held: %s", self.agent.name, tid[:8], reason[:200])
        return reason

    def _assignment_scope_reason(self, task: dict, mode: str, publish: bool = False) -> str:
        problem = assignment_problem(task, lane=self.agent.name, workspace_id=self.me.get("workspace_id", ""),
                                     mode=mode)
        if problem is None:
            seen = self.store.mark(self.agent.name, task["id"], "assignment_preflight") if publish else None
            if seen and seen[0]:
                self.store.mark(self.agent.name, task["id"], "assignment_preflight", "")
            return ""
        evidence = json.dumps(problem, sort_keys=True)
        reason = (f"assignment preflight: {problem['reason']}; project={problem['project_id']}; "
                  f"next_actor={problem['next_actor']}; action: {problem['action']}")
        if publish:
            seen = self.store.mark(self.agent.name, task["id"], "assignment_preflight")
            if not seen or seen[0] != evidence:
                # Publish first: a failed comment must not acknowledge an undelivered diagnosis.
                self.mesh.add_comment(task["id"], reason + "\n\nassignment_preflight=" + evidence,
                                      key=self._note_key(task["id"], "assignment-preflight"))
                self._note_delivered(task["id"], "assignment-preflight")
                self.store.mark(self.agent.name, task["id"], "assignment_preflight", evidence)
        return reason

    def _hold_reason(self, task: dict, mode: str, reconcile: bool = False) -> str:
        if mode == source_review.MODE:
            return source_review.hold(self, task)
        if reason := self._assignment_scope_reason(task, mode, publish=reconcile):
            return reason
        if reason := self.pool.disk_hold():
            return reason
        if mode == "review" and task.get("human_gate"):
            # seen while it holds the task: the author's own question is answered when it is
            # lifted (_review_event), and nothing else reads the gate of a held review card
            seen = self.store.mark(self.agent.name, task["id"], "gate_seen")
            if not seen or now() - (parse_time(seen[1]) or now()) > dt.timedelta(minutes=10):
                self.store.mark(self.agent.name, task["id"], "gate_seen", "1")
        reason = static_skip_reason(task, self.agent.policy, now())
        if (reason.startswith("start_after ") and reconcile
                and self.effects.reconcile_orphan_schedule(task)):
            # the schedule was left by a wait that has ended (ours or another lane's): gone now
            task = dict(task, start_after=None)
            reason = static_skip_reason(task, self.agent.policy, now())
        if reason:
            return reason
        from . import access_recovery
        if access_recovery.held(self.store, self.agent.name, task["id"]):
            return access_recovery.REASON
        if reason := self._repo_preflight_hold(task, mode):
            return reason
        self._gate_event(task)
        self._route_event()
        if self._agent_gate_hold:
            reason, until, source = self._agent_gate_hold
            if source in self._gate_hold and time.monotonic() < until:
                return f"gate: {reason}"
        held = self._gate_hold.get(task["id"])
        if held and time.monotonic() < held[1] and (len(held) < 3 or held[2] == (task.get("updated_at") or "")):
            return f"gate: {held[0]}"
        writer = self._local_writer(task["id"])
        if writer:
            if reconcile:
                self._log_hold("start", task["id"][:8], writer, episode="writer")
            return f"gate: {writer}"
        if mode == "work":
            waiting = self._cap_wait(task["id"])
            if waiting and not self._inputs_changed(task, waiting):
                if not self._cap_day_rolled(task, waiting):
                    return f"{WAITING_FOR_INPUT}{waiting.get('kind') or 'cap'}"
        observed = self._cap_observation(task["id"])
        event_ready = bool(observed and observed.wait.get("cap_wake"))
        if observed and not event_ready:
            if observed.wait.get("cap_override_consumed"):
                return ("observed WAIT; instruction reserved for attempt "
                        f"{observed.wait['cap_override_consumed']}; ambiguous spawn outcome requires writer verification")
            return "daily turn budget spent; observed WAIT unresolved; waits for its event or addressed project lead instructions"
        failed = [(parse_time(a.updated_at), a.note or "") for a in self.store.by_state(self.agent.name, ("failed",))
                  if a.task_id == task["id"]]
        failed = [f for f in failed if f[0]]
        refed = self.store.mark(self.agent.name, task["id"], GAVE_UP_REFED) if mode == "work" else None
        if refed and (refed_at := parse_time(refed[1])) is not None:
            failed = [f for f in failed if f[0] > refed_at]     # the re-feed started the card over
        budget_until = self._budget_backoff.get(task["id"])
        if budget_until is not None and (self._task_backoff.get(task["id"]) != budget_until
                                         or time.monotonic() >= budget_until):
            self._budget_backoff.pop(task["id"], None)        # expired or replaced by another backoff
            budget_until = None
        if budget_until is not None and failed:
            at, note = max(failed, key=lambda f: f[0])
            # a lead that could not take a spent-budget task kept it until tomorrow: a new
            # comment releases that the same way as the no-lead hold below
            if note.startswith(DAILY_CAP_NOTES) and self._new_comment_since(task["id"], at):
                self._task_backoff.pop(task["id"], None)
                self._budget_backoff.pop(task["id"], None)
        if time.monotonic() < self._task_backoff.get(task["id"], 0):
            if task["id"] in self._budget_backoff and event_ready:
                pass                         # the event lifts only this budget backoff
            elif task["id"] in self._budget_backoff:          # still its own deadline (checked above)
                return "daily turn budget spent; waits for tomorrow (UTC) or a new comment"
            elif not self._backoff_lifted(task):
                return "backing off after a failed start"
        elif task["id"] in self._backoff_inputs:
            self._backoff_inputs.pop(task["id"], None)         # over: its record goes with it
            self._backoff_checked.pop(task["id"], None)
        if failed:
            at, note = max(failed, key=lambda f: f[0])
            if note.startswith("wait correction required:"):
                if not self._correction_rearmed(task["id"], at):
                    return "wait correction required; waits for a foreign correction comment or own continue_next with a repair note"
            elif note.startswith(DAILY_CAP_NOTES):
                # the per-day budget is spent: a restart today only runs one turn into the same
                # cap (no lead to take it). It waits for the next UTC day or a new comment; after
                # either, no cooldown applies and the other holds below still decide.
                if not event_ready and at.date() == now().date() and not self._new_comment_since(task["id"], at):
                    return "daily turn budget spent; waits for tomorrow (UTC) or a new comment"
            elif (note.startswith(("gave up:", "no readable outcome:"))
                  and "without a readable outcome" in note):
                # The no-outcome notice promises input, not a timed retry. Keep legacy
                # failed rows held across restart too; our own NEXT is not new input. A give-up
                # nobody could take (already re-fed that day) also starts on the next UTC day.
                rolled = note.startswith("gave up:") and at.date() < now().date()
                if not rolled and not self._new_comment_since(task["id"], at):
                    return "no readable outcome; waits for a comment from someone else"
            elif self._failed_recently(task["id"], at):
                return "failed recently; waits for a new comment"
        cached = self._hold_cache.get(task["id"])
        if cached and cached[0] == (task.get("updated_at") or ""):
            # A blocker closing, a child moving or a merge request changing does not touch
            # this task's updated_at: dependency and own-work verdicts are re-read after
            # 2 min, other review/epic verdicts after 10.
            ttl = 120 if cached[2].startswith(("blocked by", "review: the agent's own work",
                                                "dependencies unreadable")) else 600
            if (time.monotonic() - cached[1] < ttl
                    and time.monotonic() < self._hold_deadline.get(task["id"], float("inf"))):
                return cached[2]
        self._hold_deadline.pop(task["id"], None)
        self._hold_cache.pop(task["id"], None)   # re-read now: an empty verdict must not leave a stale hold
        if mode == "review":
            verdict = self._review_hold(task)
        else:
            try:
                pairs = blocking_edges(self.mesh, self.cats, task["id"])
                blockers = [b for b, _edge in pairs]
                if blockers and self._prep_cleared(task, [e for _b, e in pairs]):
                    blockers = []                # prep may start; the edges stay open for Mesh
            except MeshError as e:
                verdict = f"dependencies unreadable ({e.status})"   # cached below: do not ask each pass
                self._hold_cache[task["id"]] = (task.get("updated_at") or "", time.monotonic(), verdict)
                return verdict
            verdict = self._blocked_verdict(blockers) if blockers else self._family_hold(task)
        if verdict:
            self._hold_cache[task["id"]] = (task.get("updated_at") or "", time.monotonic(), verdict)
        return verdict

    def _prep_cleared(self, task: dict, edges: list[dict]) -> bool:
        """next-action v1 (opt-in): the prep stage may start past typed blockers, once per
        projection generation. Any doubt (read error, other version, gate on prep) keeps the hold."""
        self._prep_pending.pop(task["id"], None)
        if not getattr(self.agent, "next_action_prep", False):
            return False
        try:
            projection = self.mesh.next_action(task["id"])
        except MeshError as e:
            log.info("%s: #%s next-action unreadable (%s); held", self.agent.name, task["id"][:8], e.status)
            return False
        generation, why = next_action.clearance(task["id"], edges, projection)
        if not generation:
            log.debug("%s: #%s next-action: %s", self.agent.name, task["id"][:8], why)
            return False
        if next_action.dispatched(self.store, self.agent.name, task["id"], generation, projection):
            return False
        self._prep_pending[task["id"]] = (generation, projection)
        return True

    def _blocked_verdict(self, blockers: list[dict]) -> str:
        """``blocked by …``; a blocker in backlog comes first and is named as such:
        nobody feeds backlog, so this task would otherwise wait without a word."""
        def in_backlog(b: dict) -> bool:
            try:
                return self.cats.category(b) == "backlog"
            except MeshError:
                return False
        parked = [b for b in blockers if in_backlog(b)]
        ids = ", ".join(b["id"][:8] for b in parked + [b for b in blockers if b not in parked])
        return (BACKLOG_BLOCKER if parked else "blocked by ") + ids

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
        command = getattr(self.agent, "source_review_command", [])
        if not command:
            return []
        identity = getattr(self, "me", None)
        agent_id = identity.get("id") if isinstance(identity, dict) else None
        if not isinstance(agent_id, str) or not agent_id:
            return []  # no external admission without a known reviewer identity
        external = []
        for unit in source_review.discover(command, agent_id, self.agent.name,
                                          getattr(self.agent, "source_review_timeout_seconds", 3)):
            tid = unit["source_task_id"]
            if tid in held:
                continue
            try:
                task = self._task(tid)
            except MeshError:
                continue  # an unreadable source never changes the ordinary feed
            if (source_review.source_allowed(self, unit, task)
                    and not self.store.mark(self.agent.name, tid, source_review.mark_key(unit))):
                external.append(dict(task, _mode=source_review.MODE, _source_review=unit))
        return external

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
                        or (pool_full and mode != source_review.MODE and not self._workspace_free_candidate(t, mode))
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
        self._pool_hold = ""                   # only what this tick measured
        if room <= 0:
            return room
        if self.paused() or time.monotonic() < self._starts_paused_until or self._outage_paused():
            self._break_review_streaks()
            return room
        if self.host_hold() or not self.ramp.open():
            self._break_review_streaks()
            return room                        # host short of memory, overloaded or ramping up: no new sessions
        if self.pool.disk_hold():
            self._pool_full()
            self._break_review_streaks()
            return room
        reviews = 0
        kept = False                           # the ramp kept this tick's slot for another lane's root
        passed_over: list[str] = []
        self._ship_declared.clear()
        for task in self.candidates():
            if (room <= 0 or time.monotonic() < self._starts_paused_until or self.paused()
                    or not self.ramp.open()):
                self._break_review_streaks()
                break                          # a start just paused the agent, an operator token landed, or the ramp spaces starts
            self._between()
            tid = task.get("id") or ""
            if tid in self._ship_declared:
                continue                       # a pass in this loop parked it on its merge wait: the feed row is stale
            if not self.ramp.ready(tid, 0 if task.get("human_gate") else self._ramp_weight(tid)):
                if not kept:
                    kept = True
                    self._break_review_streaks()
                continue                       # the ramp keeps the next slot for a heavier wait root
            if (task.get("_mode") != source_review.MODE and self._pool_full()
                    and not self._workspace_free_candidate(task, task.get("_mode", "work"))
                    and not self._carry_fits(tid)):
                self._break_review_streaks()
                continue                       # a later typed decision may need no Git slot
            review = task.get("_mode") == "review"
            if review and reviews >= self.cfg.review_starts_per_tick:
                continue
            self._start_held = False
            self._gate_asked = False
            ordered = "_queue_order_fairness" in task
            if ordered:
                task["_queue_order"] = {"fairness": task.pop("_queue_order_fairness"),
                                        "passed_over": passed_over.copy()}
            try:
                started = self._start_one(task)
                if review and (started or self._gate_asked):
                    # the per-tick review slot is spent by a review the gate was asked about, not by
                    # one held locally: a held review first in the list would otherwise take the only
                    # slot every tick, and the reviews after it would never even be tried
                    reviews += 1
                if started:
                    room -= 1
                elif self._start_held:
                    break                          # the gate holds (pool full, …): do not ask per task
                elif ordered:
                    passed_over.append(task["id"])
            except Exception as e:
                if review and self._gate_asked:
                    reviews += 1                   # it reached the gate: the slot is spent
                log.warning("%s: start #%s failed: %s", self.agent.name, task["id"][:8], e)
                self._backoff_on_input(task, time.monotonic() + self.cfg.abort_backoff_minutes * 60)
        return room

    def _break_review_streaks(self) -> None:
        """A hold of the whole runner (quota pause, memory, full worktree pool) means the start gate was
        not asked this tick: refusals on either side of it are not consecutive, so the streaks start over."""
        if self.cfg.review_gate_hold_minutes > 0:
            self.store.clear_marks(self.agent.name, "review_gate_hold")

    def _pool_full(self) -> bool:
        """Every worktree of a repo is leased: open tasks of this agent hold them, and waiting
        ones do not count against the cap. A start now would check a task out only to abort it
        and ask an operator to clean slots that are in use; hold quietly until one frees."""
        full = [r.name for r in self.lane_repos if self.pool.full(r.name)]
        hold = self.pool.disk_hold()
        if full and not hold:
            held = len(self.store.by_state(self.agent.name, ACTIVE + ("waiting", "ready")))
            hold = f"worktree pool full: {', '.join(full)} ({held} open tasks hold them)"
            if stuck := self.pool.held_slots(full):
                hold += "; held: " + "; ".join(stuck)
        if bool(hold) != self._pool_hold_logged:        # log the edges, not every tick
            self._pool_hold_logged = bool(hold)
            log.info("%s: starts %s", self.agent.name, f"held: {hold}" if hold else "resume: a worktree is free")
        self._pool_hold = hold
        return bool(hold)

    def _start_one(self, task: dict, *, overflow_retry: bool = False) -> bool:
        if task.get("_mode") == source_review.MODE:
            return source_review.start(self, task)
        if not overflow_retry:
            self._overflow_feed, self._overflow_reason = None, ""
        backoff = time.monotonic() + self.cfg.abort_backoff_minutes * 60
        mode = task.get("_mode", "work")
        queue_trace = task.pop("_queue_order", None)
        from . import cap_rearm
        if self.hold_reason(task, mode):
            return False
        if mode == "work" and self._ship_merge_wait(task, "work"):
            # handed back after a reviewer's SHIP on the head: the runner declared the merge wait, the gate
            # runs without the author; the author's session starts on the gate's answer (_resume_one)
            return False
        rearm = cap_rearm.pending(self.store, self.agent.name, task["id"]) if mode == "work" else None
        cap = self.cfg.daily_start_cap
        news = ""
        # review feeds have their own refeed rule (_review_hold); the cap is for work starts
        # a decision request is reopened per question of its requester: its starts are answers, not a loop
        if cap and mode != "review" and DECISION_REQUEST_LABEL not in (task.get("labels") or []):
            starts = self.store.starts_today(self.agent.name, task["id"])
            if starts >= cap and self._cap_wait(task["id"]):
                # a capped task that got past hold_reason has new input, and that input is the news: one
                # more start, not counted, then the cap again. An operator's rearm is a permission, not
                # news: that start keeps counting (cap_rearm).
                if not rearm:
                    news = self._cap_wake_reasons.get(task["id"]) or "new input after the start cap"
            else:
                # the fingerprint first, the news check second: an event between them is seen by
                # the check, one after them changes the fingerprint and wakes the task
                fp = self._fingerprint_or_none(task) if starts >= cap else None
                news = self._start_news(task)
                if starts >= cap:
                    if news and fp is not None:
                        log.info("%s: #%s start cap not applied: %s", self.agent.name, task["id"][:8], news)
                    else:
                        self._start_cap(task, cap, fp)
                        return False
        self._gate_task_only = False
        self._gate_asked = True
        began = time.monotonic()
        reason, gate = self._gate("reserve", task["id"], mode)
        if reason:
            self._turn_end(task["id"], mode, None, gate, "held")
            # a hold of this one task (a human gate on it) must not stop the agent's other starts;
            # it stands until the task changes (an answer lifts the gate) or 10 min pass
            wake = hold_wake(gate) if self._gate_task_only else None
            if wake:
                ttl = HOLD_WAKE_GUARD_SECONDS        # a declared wait on its wake file (_gate_event)
            else:
                ttl = (TASK_HOLD_SECONDS if self._gate_task_only and not route_pending_hold(reason)
                       else GATE_HOLD_SECONDS)
            until = (self._agent_gate_hold[1] if not self._gate_task_only and self._agent_gate_hold
                     else time.monotonic() + ttl)
            self._gate_hold[task["id"]] = (reason, until, task.get("updated_at") or "", *([wake] if wake else []))
            self._start_held = not self._gate_task_only
            self._log_hold("start", task["id"][:8], reason)
            if mode == "review":
                self._review_gate_refused(task, reason)
            return False
        self._clear_hold_log(task["id"][:8], "start")
        try:
            a = self.store.create(self.agent.name, task["id"], self.agent.harness, task.get("title", ""),
                                  mode=mode, cap_rearm=rearm["id"] if rearm else None,
                                  queue_order=queue_trace)
        except sqlite3.IntegrityError:
            self._turn_end(task["id"], mode, None, gate, "not-started")
            return False
        if overflow_retry:
            self._overflow_attempt = a.id
        self._remember_gate(a, gate)
        if mode == "work":
            self.store.mark(self.agent.name, task["id"], HANDBACK_WAIT, "")   # this start supersedes it
        if news:
            self.store.event(a.id, "informed_start", news)       # not a start of the daily_start_cap
        woken = self._cap_wait(task["id"])
        if woken:
            self.store.mark(self.agent.name, task["id"], CAP_WAIT, "")      # the new input is being worked
            log.info("%s: #%s woke after %s: %s", self.agent.name, task["id"][:8], woken.get("kind") or "cap",
                     self._cap_wake_reasons.pop(task["id"], "") or "new input")
        self._start_marks = [("", began), ("reserve", time.monotonic())]
        try:
            started = self._start_attempt(task, mode, a, backoff)
        except BaseException:
            cur = self.store.get(a.id)
            if not (cur and cur.pid):
                self._release_gate(a, "not-started")
            raise
        finally:
            self._start_mark("end")             # from the last named step: the spawn, or an early return
            self._log_slow_start(a)
        generation, projection = self._prep_pending.pop(task["id"], None) or ("", None)
        if started and generation:
            # recorded only now that the attempt really started: a refused start is retried
            next_action.record(self.store, self.agent.name, task["id"], generation, a.id, projection)
            self.store.event(a.id, "next_action_prep", generation)
            log.info("%s: #%s prep started on next-action generation %s", self.agent.name, task["id"][:8], generation)
        if not started:
            self._release_gate(a, "not-started")
            if not overflow_retry and self._overflow_feed == task["id"]:
                self._lift_overflow_hold(task["id"])
                log.info("%s: #%s slot table full on its profile; overflow fed now",
                         self.agent.name, task["id"][:8])
                return self._overflow_refeed(task, a)
        return started

    def _start_mark(self, name: str) -> None:
        """The end of one step of the start in progress (``_start_one``): a slow start is logged with its
        steps. One start of a lane with twelve repositories took 4 to 14 minutes, and the slow-tick line named
        only the phase ``start``."""
        marks = getattr(self, "_start_marks", None)
        if marks is not None:
            marks.append((name, time.monotonic()))

    def _log_slow_start(self, a: Attempt) -> None:
        marks, self._start_marks = getattr(self, "_start_marks", None) or [], None
        if len(marks) < 2 or marks[-1][1] - marks[0][1] < SLOW_START_SECONDS:
            return
        steps = [(name, at - marks[i][1]) for i, (name, at) in enumerate(marks[1:])]
        log.warning("%s: #%s start took %.0fs (%s)", self.agent.name, a.task8, marks[-1][1] - marks[0][1],
                    ", ".join(f"{name} {secs:.0f}s" for name, secs in steps))

    def _overflow_refeed(self, task: dict, superseded: Attempt) -> bool:
        """Feed a card again at once after its admit was refused on a full slot table and the gate
        asked for an overflow route. The refused attempt is only superseded, and its lifecycle
        event is written once the overflow feed has answered, so the event log shows a capacity
        hold only for a card that really stays held:

          the overflow feed started it          -> not a hold: "overflow: ... started"
          the overflow feed made its own attempt -> that attempt's end is the one on record
                                                   (a second slot refusal is its capacity hold)
          the overflow feed held before any      -> the refused admit's hold, as before
          attempt (no open profile at reserve)

        One event per attempt either way."""
        reason, self._overflow_reason, self._overflow_attempt = self._overflow_reason, "", None
        started = False
        try:
            started = self._start_one(task, overflow_retry=True)
        finally:
            if started:
                note = f"{OVERFLOW_SUPERSEDED}; started on its overflow route"
            elif self._overflow_attempt:
                note = f"{OVERFLOW_SUPERSEDED}; the overflow feed did not start it either"
            else:
                note = f"held: {reason}"
            self._overflow_attempt = None
            self.emit("aborted", self.store.get(superseded.id) or superseded, note=note[:300])
        return started

    def _start_attempt(self, task: dict, mode: str, a: Attempt, backoff: float) -> bool:
        # Cold readiness holds must retain the requested scope across restart.
        # This is not admission: checkout, ownership and fresh scope are still
        # checked below, and recovery revalidates the request before any lease.
        self.store.mark(self.agent.name, a.task_id, RECEIPT_KEY,
                        json.dumps({"attempt": a.id, "scope":
                                    "metadata-only" if metadata_only(task, mode) else "workspace"}))
        try:
            env = self._fresh_env(a.task_id)
            self._start_mark("env")
            if not self._launch_ready(a, env, ("starting",)):
                return False
            text_only = self._neurohub_text_scope(a, task, env)
            if not (text_only or metadata_only(task, mode)) and self._repo_preflight_refused(a, task, backoff):
                return False                   # before any Mesh checkout, lease or model turn
            self._start_mark("preflight")
            acquired = self._acquire(a)
            self._start_mark("checkout")
            if not acquired:
                self.life.to_aborted(a, note="checkout refused")
                self._task_backoff[task["id"]] = backoff
                return False
            # The pool fetches with the agent's own identity. Reject a known auth
            # hold before taking worktrees or changing product status, including
            # tasks that have never run (and therefore have no progress to park).
            blocked = self._auth_blocked(a, env)
            if blocked:
                # A profile hold is durable even without a fallback policy. Keep
                # one ready attempt so a restart or the next feed tick cannot
                # create another aborted start against the same held profile.
                self._authentication_failed(a, blocked, current_route=True)
                self._start_held = True
                return False
            # Labels can change between listing and checkout. Only a fresh,
            # still-owned typed request may skip repository admission.
            task = self._task(a.task_id)
            if not self._still_ours(task, mode):
                self._finish(a, "completed", "task left the agent before starting")
                return False
            owner_turn = bool(self.agent.policy.human_gate and task.get("human_gate"))
            if owner_turn and not self._gate_decision_for(task, consume=True, attempt_id=a.id):
                self._finish(a, "aborted", "waiting for a human decision")
                return False
            if held := self._schedule_hold_reason(a, task, owner_turn=owner_turn):
                # a start_after written after the selection read the card (the selection holds by it only
                # from then on): no turn before that date; the checkout goes back with the attempt
                self.store.event(a.id, "schedule_held", json.dumps({"reason": held, "at": "start"}))
                log.info("%s: #%s held: %s (start: checkout released, no turn)", self.agent.name, a.task8, held)
                self._finish(a, "aborted", f"held: {held}")
                # a feed that still lags behind the date does not check the card out again every tick
                self._task_backoff[a.task_id] = time.monotonic() + GATE_HOLD_SECONDS
                return False
            text_only = self._neurohub_text_scope(a, task, env)
            no_workspace = text_only or metadata_only(task, mode)
            journal = [] if no_workspace else self._ownership_checkpoints(a, task)
            # a turn-cap continuation goes on in the card's own working copies (``_turn_cap_carry``)
            carried_from, carried = (frozenset(), {}) if no_workspace else self._turn_cap_carry(a.task_id, a.id)
            if not no_workspace and any(self.pool.full(r.name)
                                        and not self.pool.inheritable(carried.get(r.name), carried_from)
                                        for r in self.lane_repos):
                self._finish(a, "aborted", "workspace admission held after scope refresh")
                self._task_backoff[a.task_id] = time.monotonic() + GATE_HOLD_SECONDS
                return False
            self.store.mark(self.agent.name, a.task_id, RECEIPT_KEY,
                            json.dumps({"attempt": a.id, "scope":
                                        "neurohub-text" if text_only else
                                        "metadata-only" if no_workspace else "workspace"}))
            had_workspaces = bool(self.pool.leased_to(a.id))
            self._start_mark("task")           # auth, the card read again, its checkpoints and carried slots
            previous = {} if no_workspace else {**self._previous_workspaces(a), **carried}
            inheritable = {name: p for name, p in carried.items() if self.pool.inheritable(p, carried_from)}
            if journal:
                # Adoption durably recorded the source inventory before the first restore.
                try:
                    paths, _ = self.pool.restore(a.id, expected_repos={r["repo"] for r in journal})
                except RestoreRefused as e:
                    self._restore_refused(a, e)
                    raise
                self.store.update(a, workspaces=paths)
                self.store.db.execute("UPDATE workspace_checkpoints SET phase='active' "
                                      "WHERE owner=? AND attempt=?", (self.pool.owner, a.id))
                paths += self._admit_lane_repos(self.store.get(a.id) or a)
            else:
                paths = []
                for r in ([] if no_workspace else self.lane_repos):
                    paths.append(str(self.pool.lease(a.id, r.name, preferred_path=previous.get(r.name),
                                                     inherit_from=carried_from)))
                    self.pool.between_repos()
            self._start_mark("workspaces")
            inherited = [p for p in inheritable.values() if p in paths]
            if inherited:
                self.store.event(a.id, "turn_cap_carry", json.dumps({"from": sorted(carried_from),
                                                                     "inherited": inherited}))
                log.info("%s: #%s turn-cap continuation goes on in its own held worktree(s): %s",
                         self.agent.name, a.task8, ", ".join(inherited))
        except MeshError:
            self._finish(a, "aborted", "task unreadable after checkout; no turn started")
            self._task_backoff[a.task_id] = backoff
            return False
        except WorkspaceError as e:
            if isinstance(e, BranchInUse):
                # No child has launched. Return any partial restore before holding this one
                # ready attempt; its journal, not a fresh lease, drives the retry after release.
                if self.pool.leased_to(a.id):
                    self._suspend_workspaces(a, "start")
                    self.store.update(a, workspaces=[r["source"] for r in self.pool._checkpoint_rows(a.id)])
                self._release_checkout(a)
                self.life.to_ready(a, note=str(e))
                self._hold_for_branch(a, e)
                return False
            self._finish(a, "aborted", f"workspace: {e}")
            if isinstance(e, (InventoryError, RestoreRefused)):
                # this card's snapshots or working copies: hold the card, keep the lane starting the
                # others (live: 7 lanes stood 8 hours behind one such card each)
                self._task_backoff[task["id"]] = backoff
                log.warning("%s: #%s start held %d min: %s", self.agent.name, a.task8,
                            self.cfg.abort_backoff_minutes, e)
                # one note per distinct fault of the card, not per attempt or day: the card retries
                # after its backoff, and the same fault on every retry says nothing new
                if self.store.claim(self.agent.name, task["id"], "workspace_fault", f"{type(e).__name__}: {e}"):
                    self._comment(task["id"], f"cannot start this card: {e}. The lane's other cards go on; an "
                                              "operator must inspect it (`mesh-runner slots`).",
                                  key=f"workspace-task|{a.id}")
                    self.store.event(a.id, "notified", "workspace task fault")
                return False
            if not str(e).startswith("no free worktree"):
                # fetch/auth/disk: an operator problem of the agent, not of this task —
                # stop starting anything for a while, say it in status, write nothing on tasks
                self._starts_paused_until = backoff
                self._start_error = f"workspace: {str(e)[:240]}"
                log.warning("%s: starts paused %d min: %s", self.agent.name, self.cfg.abort_backoff_minutes, e)
                return False
            self._task_backoff[task["id"]] = backoff
            if not self.store.recent(self.agent.name, task["id"], "aborted-notified", 86400):
                self._comment(task["id"], f"cannot start: {e}. An operator must clean or free worktrees "
                                          "(`mesh-runner slots`).", key=f"pool-full|{a.id}")
                self.store.event(a.id, "notified", "pool full")
                self.life.to_aborted_notified(a)
            return False
        except TaskEnvHeld as exc:
            self._hold_task_env(a, str(exc), ("starting",))
            return False
        except (RuntimeError, OSError, subprocess.SubprocessError) as e:   # env command refused/missing/hung
            self._finish(a, "aborted", str(e)[:300])
            self._starts_paused_until = backoff
            self._start_error = str(e)[:240]
            log.warning("%s: starts paused %d min: %s", self.agent.name, self.cfg.abort_backoff_minutes, e)
            return False
        self._start_error = ""
        self._restore_succeeded(a)           # the card has its working copies: a refusal streak ends
        self.store.update(a, workspaces=paths)
        a = self.store.get(a.id) or a
        reason, gate = self._gate("admit", a.task_id, mode, a, self._gate_of(a))
        self._start_mark("admit")
        if gate:
            self.store.mark(self.agent.name, a.task_id, "gate", json.dumps(gate))
        if reason and overflow_requested(gate) and self._overflow_feed is None:
            self._overflow_feed = task["id"]          # _start_one feeds it again at once
            self._overflow_reason = reason
            self._log_hold("start at admit", a.task8, reason)
            # superseded, not held: its event waits for the overflow feed's answer (_overflow_refeed)
            self._finish(a, "aborted", OVERFLOW_SUPERSEDED, emit=False)
            return False
        if reason:
            self._gate_hold[task["id"]] = (reason, time.monotonic() + GATE_HOLD_SECONDS)
            self._start_held = not writer_hold(reason)     # a writer hold is this card's alone
            self._log_hold("start at admit", a.task8, reason)
            self._finish(a, "aborted", f"held: {reason}")
            if mode == "review":
                self._review_gate_refused(task, reason)
            return False
        self._clear_hold_log(a.task8)                 # started: every hold episode of this task is over
        prompt, before_spawn, observed = self._prepare_first_start(a, task)
        keep, why, loss = self._ownership_return_verdict(a, task)
        if why:
            self.store.event(a.id, "ownership_return", json.dumps({
                "task": a.task_id, "lane": self.agent.name, "attempt": a.id, "turn": a.turns + 1,
                "previous_attempt": loss.get("attempt", ""), "intent": "resume" if keep else "start",
                "reason": why, "restart_reason": "" if keep else why,
                "observed_assignee": loss.get("observed_assignee", ""),
                "observed_status": loss.get("observed_status", ""),
                "source": "runner_admission"}))
        if keep:
            # spawn keeps the fallback: a harness that does not know the session starts fresh in this turn
            # the kept session belongs to the routed harness (checked by the verdict): carry it on the
            # attempt, else the spawn reads native -> routed as a harness switch and drops the session
            self.store.update(a, session_id=keep, harness=self._routed_harness)
            a = self.store.get(a.id) or a
            first = prompt
            added = sorted(set(a.workspaces) - set(loss.get("workspaces") or []))
            if added:
                prompt += ("\n\n[runner] More working copies are leased to this card now than your session had; "
                           "the earlier ones are unchanged. New: " + ", ".join(added) + "\n")
            if why == "ownership_return_other_owner":
                prompt += ("\n\n[runner] The card returned to this lane after another agent held it; this is "
                           "your own earlier session. What that agent wrote and did is new to you: read the "
                           "card's comments since your last turn, and check your worktree (`git status`, "
                           "`git log`, the merge request head) before continuing, in case the branch moved.\n")
            elif why == "decision_request_reopened":
                prompt += ("\n\n[runner] This decision request was answered and closed, and its asker opened it "
                           "again with the next question; this is your own earlier session on it. The question to "
                           "answer now is in the request's newest comments: answer that one, on the asking card.\n")
            else:
                prompt += ("\n\n[runner] The card returned to this lane after a status roundtrip; this is your "
                           "own earlier session. Re-read the card's latest comments before continuing.\n")
        if not self._spawn(a, prompt, resume=bool(keep), expect=("starting",), env=env,
                           **({"first_prompt": (lambda: first)} if keep else {}),
                           **({"before_spawn": before_spawn} if before_spawn else {})):
            # Routing may reload the Attempt inside _spawn; the Store owns state.
            a = self.store.get(a.id) or a
            if a.state == "ready" and (a.note.startswith(("launch readiness ", NEUROHUB_ENV_HOLD))
                                       or a.note.endswith(PAUSE_DENIAL)):
                # Only this cold start's fresh leases may be returned. Resume
                # holds retain progress; unsafe fresh slots are held by release().
                # An inherited working copy is the card's work, not a fresh lease: the attempt keeps it,
                # and only the fresh leases of the other repositories go back.
                fresh = [p for p in paths if p not in inherited]
                if not had_workspaces and (fresh or not inherited):
                    try:
                        self.pool.release(a.id, paths=fresh if inherited else None)
                    except WorkspaceError:
                        self.store.event(a.id, "launch_readiness_cleanup_held", "workspace release refused")
                    self.store.update(a, workspaces=self.pool.leased_paths(a.id))
                return False
            # A sibling could have established the hold after our preflight.
            # Nothing ran, so return these fresh leases instead of filling the pool.
            self._finish(a, "aborted", a.note)
            self._task_backoff[task["id"]] = time.monotonic() + GATE_HOLD_SECONDS
            return False
        if why:
            self.store.mark(self.agent.name, a.task_id, self.OWNERSHIP_LOSS, "")   # the verdict is spent by a real launch
        if carried_from:
            self.store.mark(self.agent.name, a.task_id, self.TURN_CAP_CARRY, "")   # so is the turn-cap carry
        self._first_start_succeeded(a, task, observed)
        return True

    REPO_PREFLIGHT = "repo_preflight"

    def _repo_preflight_refused(self, a: Attempt, task: dict, backoff: float, resume: bool = False) -> bool:
        """Refuse a code/review start whose required repository this lane cannot reach, before any
        lease or model turn. One durable handoff comment per distinct fact set; transient slot
        waits are left to the existing pool hold. Never changes config, clones or other leases."""
        if not self.gitlab:
            return False
        try:
            links = self.mesh.vcs_links(a.task_id)
        except (MeshError, OSError) as e:
            log.warning("%s: repository preflight skipped for #%s, VCS links unreadable: %s",
                        self.agent.name, a.task_id[:8], e)
            return False                       # unreadable is not a refusal: the normal path decides
        approved = [s for ag in self.cfg.agents for s in ag.repos]
        leased = {r["pool"].split("/", 1)[1] for r in self.pool.rows()
                  if r["attempt"] == a.id and r["state"] == "leased"}
        verdict = repo_requirements.check(
            links, self.gitlab.base_url, agent_repos=list(self.lane_repos), approved_repos=approved,
            leased_repos=leased, checkpoint_open=bool(self.pool._checkpoint_rows(a.id)),
            resuming=bool(a.workspaces), pool_full=self.pool.full, config_only=resume,
            access=self.access.current)
        if not verdict.durable:
            return False
        seen = self.store.mark(self.agent.name, a.task_id, self.REPO_PREFLIGHT)
        key = self._repo_preflight_key(verdict)
        if not (seen and seen[0] == key):
            self.store.mark(self.agent.name, a.task_id, self.REPO_PREFLIGHT, key)
            self._repo_preflight_note(a.task_id, verdict)
            self.store.event(a.id, "repo_preflight_refused", json.dumps(verdict.as_dict()))
        if resume:
            self._set_resume_hold(a, backoff, f"repository preflight: {verdict.reason}")
            if verdict.needs_access:
                self._access_resume_hold[a.id] = backoff
            return True
        self.life.to_aborted(a, note=f"repository preflight: {verdict.reason}")
        self._task_backoff[a.task_id] = backoff
        if verdict.needs_access:
            self._access_backoff[a.task_id] = backoff
        return True

    def _repo_access_contact(self) -> str:
        """Who grants this lane repository access: the first of ``repo_access_contacts`` that is not
        this lane itself (by lane name or Mesh name; a lane's own mention files no card). "" = none."""
        own = {self.agent.name.casefold(), str((self.me or {}).get("name") or "").casefold()}
        return next((c for c in self.cfg.repo_access_contacts if c.casefold() not in own), "")

    def _repo_preflight_key(self, verdict) -> str:
        """The stored handoff mark: the fingerprint, plus the addressee of an access refusal, so the
        same facts are handed off once per addressee (a card refused before addressing existed, or
        under another contact, is addressed once more)."""
        contact = self._repo_access_contact() if verdict.needs_access else ""
        return verdict.fingerprint + (f"@{contact}" if contact else "")

    def _repo_preflight_note(self, task_id: str, verdict) -> None:
        """The one handoff comment of a refusal. An access refusal opens with ``@<contact>`` at the
        start of a line and no ``[runner`` prefix, so the contact's runner files a request card for
        it (``deliver_mentions``); runner-side reasons keep the plain runner comment."""
        contact = self._repo_access_contact() if verdict.needs_access else ""
        facts = verdict.as_dict()
        key = self._note_key(task_id, "repo-preflight")
        if not contact:
            if self._comment(task_id, verdict.text() + "\n\nrepo_preflight=" + json.dumps(facts), key=key):
                self._note_delivered(task_id, "repo-preflight")
            return
        tail = "\n\nrepo_preflight=" + json.dumps({**facts, "next_actor": contact})
        lane = str((self.me or {}).get("name") or "") or self.agent.name
        try:
            self.mesh.add_comment(task_id, verdict.text(addressee=contact, lane=lane) + tail, key=key)
            self._note_delivered(task_id, "repo-preflight")
        except MeshError as e:
            log.warning("%s: comment on #%s failed: %s", self.agent.name, task_id[:8], e)

    REPO_HOLD_RECHECK_SECONDS = 600

    def _repo_preflight_hold(self, task: dict, mode: str) -> str:
        """A card already refused for a repository this lane cannot reach is held, without a new attempt.

        The refusal is durable: only an operator's config change or a change of the card's merge request
        links ends it. The start path used to learn that again every backoff period by reserving an
        attempt, refusing it and aborting it. Once the start path has refused a card
        (the ``repo_preflight`` mark), the same
        check runs here, before any attempt exists, and the card shows why it is not started.

        The facts are re-read at most every ``REPO_HOLD_RECHECK_SECONDS`` or when the card changes. A new
        durable fact set is handed off once, like the first one; when nothing durable blocks any more the
        mark is cleared and the ordinary start decides. Unreadable links hold nothing."""
        if not self.gitlab or metadata_only(task, mode):
            return ""
        tid = task["id"]
        seen = self.store.mark(self.agent.name, tid, self.REPO_PREFLIGHT)
        if not (seen and seen[0]):
            return ""
        # the card's version, this lane's repositories and its access revision: any change asks again at once
        stamp = ((task.get("updated_at") or "") + "|" + ",".join(sorted(spec.name for spec in self.lane_repos))
                 + "|" + self.access.stamp())
        cached = self._repo_hold_checked.get(tid)
        if cached and cached[0] == stamp and time.monotonic() - cached[1] < self.REPO_HOLD_RECHECK_SECONDS:
            return cached[2]
        try:
            links = self.mesh.vcs_links(tid)
        except (MeshError, OSError):
            return ""
        approved = [spec for agent in self.cfg.agents for spec in agent.repos]
        # durable facts only: a full pool is a transient fact of the start path, and letting it into this
        # fingerprint would hand the same refusal off again every time a slot fills or frees
        verdict = repo_requirements.check(links, self.gitlab.base_url, agent_repos=list(self.lane_repos),
                                          approved_repos=approved, access=self.access.current)
        reason = ""
        if verdict.durable:
            key = self._repo_preflight_key(verdict)
            if key != seen[0]:
                self._repo_preflight_note(tid, verdict)
                self.store.mark(self.agent.name, tid, self.REPO_PREFLIGHT, key)
            reason = f"repository preflight: {verdict.reason}; required={verdict.project or '-'}"
        else:
            self.store.mark(self.agent.name, tid, self.REPO_PREFLIGHT, "")
        self._repo_hold_checked[tid] = (stamp, time.monotonic(), reason)
        return reason

    def _prepare_first_start(self, a: Attempt, task: dict) -> tuple:
        """Prepare the first real turn, including recovery before any turn ran."""
        mode, paths = a.mode, a.workspaces
        # a `model:<name>` label picks the model for every turn of this task
        model = next((str(l)[6:].strip() for l in task.get("labels") or [] if str(l).startswith("model:")), "")
        if model and not MODEL_NAME.fullmatch(model):
            log.warning("%s: #%s label model:%s ignored: not a model name", self.agent.name, a.task8, model[:40])
            model = ""
        if model or self.store.mark(self.agent.name, task["id"], "model"):
            self.store.mark(self.agent.name, task["id"], "model", model)
        self.store.mark(self.agent.name, task["id"], "override_harness",
                        self._routed_harness)
        # an `effort:<level>` label sets the reasoning effort the same way
        effort = next((str(l)[7:].strip().lower() for l in task.get("labels") or []
                       if str(l).startswith("effort:")), "")
        if effort and effort not in EFFORTS:
            log.warning("%s: #%s label effort:%s ignored: not one of %s", self.agent.name, a.task8,
                        effort[:20], ",".join(EFFORTS))
            effort = ""
        if effort or self.store.mark(self.agent.name, task["id"], "effort"):
            self.store.mark(self.agent.name, task["id"], "effort", effort)
        if mode != "review":
            self._mark_in_progress(task)
        changed = self._review_why.pop(task["id"], None) if mode == "review" else None   # dict or None
        if changed and changed.get("ci_delivery"):
            self.store.update(a, wait={**(a.wait or {}), "ci_delivery": changed["ci_delivery"]})
        observed = self._cap_observation(task["id"])
        prompt = self._first_prompt(task, mode, paths, changed, attempt_id=a.id)
        before_spawn = None
        if observed and observed.wait.get("cap_wake"):
            wait = dict(observed.wait)
            event = wait.pop("cap_wake")
            override = wait.get("cap_override") if not wait.get("cap_override_consumed") else None
            if override:
                # Reserve this exact instruction for the new attempt before
                # spawning. A crash cannot replay it into another attempt.
                consumed = dict(observed.wait)
                consumed.pop("cap_wake", None)
                consumed["cap_override_consumed"] = a.id
                original = dict(observed.wait)

                def before_spawn():
                    self.store.update(observed, wait=consumed)
                    self.store.event(observed.id, "cap_override_reserved", a.id)

                def undo():
                    # a refused launch returns the one-time instruction to the pending state
                    current = self.store.get(observed.id)
                    if current and (current.wait or {}).get("cap_override_consumed") == a.id:
                        self.store.update(current, wait=original)
                        self.store.event(observed.id, "cap_override_returned", a.id)
                before_spawn.undo = undo
                prompt += ("\n\nProject lead changed instructions (this does not mean the awaited target finished)."
                           f"\nComment {override['comment_id']} by {override['author_id']}:\n{override['body']}")
            else:
                prompt += "\n\n" + prompts.wake_prompt(task, event)
            self.store.update(a, wait={**(a.wait or {}), **wait})
        return prompt, before_spawn, observed

    def _first_start_succeeded(self, a: Attempt, task: dict, observed) -> None:
        mode = a.mode
        # A cold ownership return can have waited in ready on a branch conflict. Spend the
        # handover only after its first actual launch, just as the immediate start does.
        self.store.mark(self.agent.name, a.task_id, self.OWNERSHIP_LOSS, "")
        if observed:
            self.store.mark(self.agent.name, task["id"], "cap_observation", "")
        # marks only once the session really started: a failed start must not hold the task
        if mode == "review":
            self.store.mark(self.agent.name, task["id"], "review_fed", a.id)
            self.store.mark(self.agent.name, task["id"], "review_gate_hold", "")
            self.store.mark(self.agent.name, task["id"], "review_unstartable", "")
            self.store.mark(self.agent.name, task["id"], "review_unstartable_sig", "")
            self.store.mark(self.agent.name, task["id"], "review_gate_hold_n", "")
        elif int(task.get("subtask_count") or 0):
            self._remember_children(task)
        self._hold_cache.pop(task["id"], None)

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
        if time.monotonic() - self._last_recheck < 600:
            return
        self._last_recheck = time.monotonic()
        open_ids = {a.id for a in self.store.by_state(self.agent.name, ACTIVE + ("waiting", "ready"))}
        try:
            self.pool.audit_admin()             # holds and logs free slots whose admin link went bad
        except Exception as e:
            log.warning("%s: worktree admin audit: %s", self.agent.name, e)
        try:
            self.pool.lock_slots()              # a locked admin entry survives a foreign `git worktree prune`
        except Exception as e:
            log.warning("%s: worktree lock pass: %s", self.agent.name, e)
        try:
            for path in self.pool.recover_orphans(open_ids):
                log.info("%s: orphaned worktree %s recovered; the next lease makes a fresh slot",
                         self.agent.name, path)
        except Exception as e:
            log.warning("%s: orphaned worktree pass: %s", self.agent.name, e)
        try:
            for path in self.pool.recheck_held(open_ids):
                log.info("%s: worktree %s is clean again, returned to the pool", self.agent.name, path)
        except Exception as e:
            log.warning("%s: worktree recheck: %s", self.agent.name, e)
        try:
            self.free_dead_slots()
        except Exception as e:
            log.warning("%s: dead worktree pass: %s", self.agent.name, e)
        try:
            self.retire_ownership_snapshots()
        except Exception as e:
            log.warning("%s: ownership snapshot pass: %s", self.agent.name, e)

    def _dead_slot_reason(self, slot: dict) -> str:
        """Why a held slot's work can no longer resume in it; '' when it may still matter or cannot
        be told. A held slot is leased again only by the next start of its own card after a turn-cap
        continuation (``_turn_cap_carry``; leases otherwise take free rows only, and a WAIT restores
        into a fresh lease), so only its attempt's own task decides whether anyone will want it."""
        a = self.store.get(slot["attempt"]) if slot["attempt"] else None
        if a is None or a.agent != self.agent.name or a.state not in FINISHED_ATTEMPT:
            return ""
        try:
            task = self._task(a.task_id)
            if task is None:
                return "task no longer exists"
            category = self.cats.category(task)
        except MeshError:
            return ""                                   # unreadable now: decide on a later pass
        if category in ("done", "cancelled"):
            return f"task is {category}"
        assignee = task.get("assignee_id") or (task.get("assignee") or {}).get("id")
        if assignee != self.agent_id:
            return "task is no longer assigned to this agent"
        # still the agent's: an open attempt on the task (waiting, ready, running) is the one that
        # resumes it, and nothing here may disturb its context
        if self.store.open_for_task(self.agent.name, a.task_id):
            return ""
        hours = self.cfg.dead_slot_hours
        held_since = parse_time(slot["updated_at"])
        if hours > 0 and held_since and now() - held_since >= dt.timedelta(hours=hours):
            newer = [b for b in self.store.on_task(a.task_id)
                     if b.agent == self.agent.name and b.id != a.id and b.created_at > a.created_at]
            if not newer:
                return f"held for over {hours:g}h with no newer attempt on the task"
        return ""

    def free_dead_slots(self) -> list[str]:
        """Free held slots left dirty by finished attempts whose work cannot resume there, after
        saving the work on a never-pushed ref. Each slot is looked at once an hour, a few per pass;
        a slot whose work cannot be saved stays held."""
        freed, budget, at = [], DEAD_SLOT_PER_TICK, time.monotonic()
        for slot in self.pool.rows():
            if budget <= 0:
                break
            path = slot["path"]
            if slot["state"] != "held" or slot["note"] != DIRTY_HOLD_NOTE or not slot["attempt"]:
                self._dead_slot_seen.pop(path, None)
                continue
            if at - self._dead_slot_seen.get(path, -DEAD_SLOT_RECHECK) < DEAD_SLOT_RECHECK:
                continue
            self._dead_slot_seen[path] = at
            budget -= 1
            why = self._dead_slot_reason(slot)
            if not why:
                continue
            try:
                ref = self.pool.archive_and_free(path, expect_attempt=slot["attempt"])
            except WorkspaceError as e:
                log.warning("%s: worktree %s (attempt %s, task #%s) stays held: %s; %s", self.agent.name, path,
                            slot["attempt"][:8], (self.store.get(slot["attempt"]).task_id or "")[:8], why, e)
                continue
            freed.append(path)
            log.info("%s: worktree %s returned to the pool (%s): attempt %s, task #%s, uncommitted work saved as %s",
                     self.agent.name, path, why, slot["attempt"][:8],
                     self.store.get(slot["attempt"]).task_id[:8], ref or "(nothing to save)")
        return freed

    def _ownership_retire_reason(self, task_id: str, note: dict) -> str:
        """Why the snapshots an unspent ownership-loss note keeps no longer need keeping; '' to keep.
        The note pins them for OWNERSHIP_KEEP_DAYS (``pool_ops._ownership_kept``), but it is written once,
        when the card leaves, and a card that never returns kept 7.9k snapshots (10 GiB, live 28.11).
        Released: snapshots that hold no work at all (``WorkspacePool.checkpoints_hold_work``), and a card
        closed since (done, cancelled, gone; a done decision request may still be reopened and keeps them,
        as at settle). A decision request saved as one keeps even empty snapshots: its reopening continues
        the same session, and its few notes cost little. An unreadable card keeps them for a later pass."""
        if not note.get("snapshot_work") and note.get("decision_request") is not True:
            if not self.pool.checkpoints_hold_work(str(note["attempt"])):
                return "snapshots hold no work"
            note["snapshot_work"] = True              # decided once: the stored bytes never change
        try:
            task = self._task(task_id)
        except MeshError:
            return ""
        if task is None:
            return "task no longer exists"
        category = self.cats.category(task)
        request = note.get("decision_request") is True or DECISION_REQUEST_LABEL in (task.get("labels") or [])
        if category == "cancelled" or (category == "done" and not request):
            return f"task is {category}"
        return ""

    def retire_ownership_snapshots(self) -> list[str]:
        """Stop keeping the snapshots of this lane's ownership-loss notes that nothing will adopt
        (``_ownership_retire_reason``). The note itself stays, so a return still prefers its old paths and
        decides on its session as before; it only stops naming snapshots (``checkpointed`` false, the reason
        in ``checkpoint_released``), and the ordinary age rule of the checkpoint pass removes them. Written
        only over the very note read (a newer departure is never overwritten) and without moving its time,
        which also orders slots (``WorkspacePool._returning_sources``). A card with an open attempt is left
        alone: that attempt adopts or has adopted the snapshots."""
        from .pool_ops import OWNERSHIP_KEEP_DAYS
        since = iso(now() - dt.timedelta(days=OWNERSHIP_KEEP_DAYS))
        rows = self.store.db.execute(
            "SELECT task_id, value FROM marks WHERE agent=? AND key=? AND value<>'' AND at>=? ORDER BY at",
            (self.agent.name, self.OWNERSHIP_LOSS, since)).fetchall()
        retired, budget, at = [], OWNERSHIP_RETIRE_PER_PASS, time.monotonic()
        for task_id, value in rows:
            if budget <= 0:
                break
            try:
                note = json.loads(value)
            except ValueError:
                continue
            if not isinstance(note, dict) or not note.get("checkpointed") or not note.get("attempt"):
                continue
            if at - self._ownership_seen.get(task_id, -OWNERSHIP_RETIRE_RECHECK) < OWNERSHIP_RETIRE_RECHECK:
                continue
            self._ownership_seen[task_id] = at
            budget -= 1
            if self.store.open_for_task(self.agent.name, task_id):
                continue
            had_verdict = bool(note.get("snapshot_work"))
            try:
                why = self._ownership_retire_reason(task_id, note)
            except Exception as e:           # noqa: BLE001 - one odd note keeps its snapshots, never the pass
                log.warning("%s: #%s ownership snapshots kept: %s", self.agent.name, task_id[:8], e)
                continue
            if why:
                note["checkpointed"], note["checkpoint_released"] = False, why
            elif note.get("snapshot_work") == had_verdict:
                continue
            changed = self.store.db.execute(
                "UPDATE marks SET value=? WHERE agent=? AND task_id=? AND key=? AND value=?",
                (json.dumps(note), self.agent.name, task_id, self.OWNERSHIP_LOSS, value)).rowcount
            if changed and why:
                retired.append(task_id)
                log.info("%s: #%s ownership snapshots of attempt %s released: %s", self.agent.name,
                         task_id[:8], str(note["attempt"])[:8], why)
        return retired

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

    def _apply_access(self) -> None:
        """Hot-apply the permission: register newly allowed inventory clones in the pool. A revoked
        repository stays registered while this lane holds rows of it, so running leases, release
        and restore keep working; only new starts and turns see the narrower list."""
        if hasattr(self, "_repo_hold_checked"):
            self._repo_hold_checked.clear()       # a new revision re-reads every held card at once
        # and lifts the failed-start backoff an access refusal set: the grant is the input that refusal
        # waited for. A deadline replaced since (another failure) is that failure's and stays.
        for held, mine in ((getattr(self, "_task_backoff", None), getattr(self, "_access_backoff", None)),
                           (getattr(self, "_resume_hold", None), getattr(self, "_access_resume_hold", None))):
            if not mine:
                continue
            for key, until in mine.items():
                if held is not None and held.get(key) == until:
                    held.pop(key, None)
                    if held is getattr(self, "_resume_hold", None):
                        getattr(self, "_resume_hold_reason", {}).pop(key, None)
            mine.clear()
        if not self.access.mesh:
            return
        lane = self.lane_repos
        with_rows = {r["pool"].split("/", 1)[1] for r in self.pool.rows()}
        for spec in self.cfg.host_repositories:
            if spec not in lane and spec.name not in with_rows:
                continue
            have = self.pool.repos.get(spec.name)
            if have is None or (have != spec and spec.name not in with_rows):
                self.pool.repos[spec.name] = spec
            elif have != spec:
                log.warning("%s: inventory repository %s differs from the registered one while it has "
                            "slots; the registered clone stays until they are freed", self.agent.name, spec.name)
        self.access.note_legacy_drift(self.agent.repos, lane)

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
        # progress.step names each phase: a lane bound by the runner republishes its row from
        # inside a long phase, and a slow tick is logged with the phases that took its time
        self._settle_armed = False                 # the mid-tick passes wait for this tick's settle step
        progress.step("refresh")
        self.refresh_me()
        progress.ready()          # the cap is known: a lane without a row of its own publishes one now
        self.heartbeat()
        progress.step("releases")
        self.retry_releases()
        self.retry_gate_releases()
        self.release_stale_gates()
        delivery_requests.consume(self.cfg.state_dir, self.agent.name, self._delivery_recheck_request)
        self._step("settle")
        self.settle_finished()
        self.reap_interactive()
        self._step("wakes")
        self.check_wakes()
        self._step("requests")
        if self.cfg.workspace_readiness_v1:
            workspace_readiness.consume(self)
        workspace_requests.consume(self.cfg.state_dir, self.agent.name, self._native_rebind_request,
            spool=native_result_rebind.SPOOL, check=native_result_rebind.validate)
        workspace_requests.consume(self.cfg.state_dir, self.agent.name, self._workspace_request)
        repo_admission.consume(self.cfg.state_dir, self.agent.name, self._repo_admission_request)
        git_index_admission.consume(self.cfg.state_dir, self.agent.name, self._git_index_request)
        maintenance.consume(self.cfg.state_dir, self.agent.name, self._maintenance_request)
        self._step("mentions")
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
            reason = "paused" if paused else self.hold_reason(t, t.get("_mode", "work"))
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
    def __init__(self, cfg: RunnerConfig, lock: bool = True):
        self.cfg = cfg
        native_result_config.state(cfg)
        os.umask(0o077)                    # stream logs and the registry hold task content and tokens
        cfg.state_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        self._lock = None
        if lock:
            self._lock = launch_guard.inherited_lock(cfg)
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
        github = GitHub(cfg.github_token, cfg.github_api_url, cfg.github_orgs) if (cfg.github_orgs or cfg.github_token) else None
        gitlab = GitLab(cfg.gitlab_url, cfg.gitlab_token, github) if (cfg.gitlab_url or github) else None
        # one sqlite connection per agent: each agent ticks in its own thread (run_forever)
        self.agents = [AgentRunner(cfg, a, Store(cfg.state_dir / "runner.sqlite"), gitlab=gitlab)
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
        out = []
        for ar in self.agents:
            try:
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
        try:
            queue_wait.publish(self.store, self.cfg.state_dir / "queue-wait-requests.json",
                               self.cfg.state_dir / "queue-wait-receipts.json")
        except (OSError, ValueError, TypeError, KeyError):
            log.warning("queue WAIT manifest unavailable; demand retained")
        try:
            tmp = self.cfg.state_dir / "status.json.tmp"
            from .pool_ops import summary
            pool = summary(self.store, self.cfg.pool_root)
            if getattr(self, "answer_desk", None) is not None:
                self.answer_desk.annotate(out)
            status = {"at": iso(), "unix": stamp, "agents": out, "pool": pool,
                      "outcome_sources": self.outcome_sources()}
            try:                # runner-wide, once: holds of the logins some lane uses now
                in_use = set()
                for ar in getattr(self, "agents", ()):
                    # the runner's own connection: ar.store belongs to the lane's thread, ticking now
                    in_use |= ar._own_profiles(self.store)
                status["auth_holds"] = auth.status(self.store, self.cfg.config_path or "<runner.toml>",
                                                   profiles=in_use)
                status["harness_holds"] = harness_hold.status(self.store)
                status["start_holds"] = start_hold.status(self.store)
            except (sqlite3.Error, AttributeError):
                pass
            try:                # bound to this snapshot; a failure never carries a (stale) digest
                status["receipt"] = config_receipt.build(self.cfg, stamp)
            except Exception as e:
                log.warning("config receipt: %s", type(e).__name__)
                status["receipt"] = {"schema": config_receipt.SCHEMA, "pid": os.getpid(),
                                     "status_unix": stamp, "error": type(e).__name__}
            supervisor = getattr(self, "supervisor", None)
            if supervisor is not None and supervisor.services:     # absent while no service runs as a process
                status["services"] = supervisor.snapshot()
            roots = getattr(self, "roots", None)
            if roots is not None and roots.radar is not None:
                status["roots"] = roots.status()
            if getattr(self, "checkpoint_bytes", None) is not None:
                status["checkpoints"] = {"bytes": self.checkpoint_bytes,
                                         "budget_bytes": int(self.cfg.checkpoint_budget_gb * 1024 ** 3)}
            tmp.write_text(json.dumps(status, ensure_ascii=False, indent=1))
            tmp.replace(self.cfg.state_dir / "status.json")
        except OSError as e:
            log.warning("status file: %s", e)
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
            listed = interactive.Tmux(self.cfg.tmux_binary).all_windows()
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

    def _start_catalog(self, stop: threading.Event) -> None:
        """Apply the runtime catalog of each `[[catalog.workspace]]` and report on it (`[catalog] enabled`)."""
        if not self.cfg.catalog.enabled:
            return
        from .catalog import build_controllers, catalog_loop
        controllers = build_controllers(self.cfg)
        for ctl in controllers:
            ctl.on_change = self._pools_changed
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
        self._start_catalog(stop)
        for t in threads:
            t.start()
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
                self._prune_ignored_if_due()
                self.roots.refresh_if_due()
                self.write_status(self.snapshot())
                stop.wait(self.cfg.poll_seconds)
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
