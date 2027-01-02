"""Shared runtime constants, env builders, adapter factories, and leaf helpers for runner modules."""
from __future__ import annotations

import dataclasses
import datetime as dt
import hashlib
import os
import re
from pathlib import Path
from typing import TYPE_CHECKING

from . import config_ops_start, marks
from .adapters import registry as adapters_registry
from .adapters.base import Adapter
from .adapters.registry import (
    AUTH_HARNESSES as AUTH_HARNESSES,
    REFUSAL_COUNTERPART as REFUSAL_COUNTERPART,
)
from .neurohub_work import NEUROHUB_ENV_HOLD

if TYPE_CHECKING:
    from .config import AgentConfig
    from .limit_routing import ReleasedAdmission
    from .outcome import Outcome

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
MAX_CONSECUTIVE_NEXT = 24
ACP_IDLE_NEXT_LIMIT = 3
NEXT_STREAK_CAP = "next streak"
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

_RECEIPT_WAIT_RETIRED_GUIDANCE = (
    "invalid receipt wait: `WAIT receipt` is no longer supported; use another declared wait."
)
# ``_typed_outcome``: the typed outcome could not be read (Mesh error), as opposed to "there is none".
TYPED_UNREADABLE = object()

PROFILE_VAR = "MESH_RUNNER_PROFILE"
TASK_ROUTE_PREFIX = config_ops_start.HARNESS_LABEL_PREFIX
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
CHAT_CHECK_SECONDS = 60
TASK_ENV_HOLD = "TASK_ENV_HOLD=neurohub_pilot_not_admitted"
NEUROHUB_ROUTE_CHANGED = f"{NEUROHUB_ENV_HOLD}: the admitted route changed"
OWN_PROFILE_DAYS = 3       # a lane's status lists auth holds of the logins it launched this recently
PAUSE_DENIAL = ": op_pause"      # note suffix of a launch refused because a pause landed mid-tick
HOLD_RELOG_SECONDS = 1800
# a lane the runtime route holds with one unchanged reason this long is an incident nobody sees in
# the log: one operator alert
ROUTE_HOLD_ALERT_SECONDS = 1800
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

OVERFLOW_KEY = "TASK_ROUTE_OVERFLOW"
# The start gate's admit says the server's slot table refused this card's profile and that it
# recorded an overflow: the card's next reserve takes the next profile of its chain. That next
# reserve is due now, not after the hold and the rest of the tick (a long tick held such a card
# for over five minutes while the next profile had free slots). One more feed per call, never a loop.
# The end of a start attempt whose admit hit a full slot table and was fed again at once on an
# overflow route. Deliberately free of the capacity hold's public wording: a card that starts on
# its overflow route was never held, and the event log must not count it as held.
OVERFLOW_SUPERSEDED = "overflow: slot table full on its profile, fed again on an overflow route"

STALL_TICKS = 10
MIN_SLEEP_SECONDS = 5.0                # a slow Mesh must not turn polling into one request a second
WAKE_DEBOUNCE_SECONDS = 5.0            # events inside this window after a tick start collapse into one wake tick
STALL_MIN_SECONDS = 900.0              # a first fetch of a big repo may legitimately take minutes
PULSE_SECONDS = 30.0                   # a lane inside a long tick republishes its row at most this often
FIRST_STATUS_SECONDS = 30.0            # a new process's first status.json waits at most this long for the lanes' rows
SLOW_START_SECONDS = 60.0              # a start (reserve gate to spawn) longer than this is logged with its steps
SLOW_TICK_SECONDS = 120.0              # a tick longer than this is logged with the phases that took its time
STOP_GRACE_SECONDS = 60.0

# AgentRunner mark/runtime constants referenced by coordinators and tests.
OWNERSHIP_LOSS = "ownership_loss"
TURN_CAP_CARRY = "turn_cap_carry"
PARK_PREFIX = "park:"
MESH_RELEASED_ROWS = frozenset({"wait", "done", "review", "handoff"})
CONTEXT_ROTATE_MARK = "context_rotate"
OWN_CUTS = ("turn exceeded ", "turn watchdog: ")
ADMISSION_NOTICE = "repo_admission_notice"
WAKE_READ_FAILURES = 3
WAKE_READ_FAILURE_SPAN = dt.timedelta(hours=6)
READ_FAILURES = "wake_read_failures"
WAIT_RESOLVE = "mesh_wait_resolve"
WAIT_RESOLVED = "mesh_wait_resolved"
WAIT_RESOLVE_TRIES = 3
PARKED_CHECK_TRIES = 3
WORKSPACE_MOVES = "workspace_moves"
MOVED_NOTICE = "workspace_moved_notice"
LAUNCH_OBS_TTL = 60.0
REPO_PREFLIGHT = "repo_preflight"
REPO_HOLD_RECHECK_SECONDS = 600
GATE_SEEN_MARK = marks.MarkKey("gate_seen", scope=marks.TASK_SCOPE, codec=marks.BOOL, default=False)
OUTAGE_SINCE_MARK = marks.MarkKey("outage_since", scope=marks.TASK_SCOPE, codec=marks.ISO, default=None)
AUTH_LAUNCH_MARK = marks.MarkKey("auth_launch", scope=marks.TASK_SCOPE, codec=marks.JSON_DICT, default=None)
START_PAUSE_MARK = marks.MarkKey(START_PAUSE, scope=marks.TASK_SCOPE, codec=marks.JSON_DICT, default=None)
START_REFUSED_MARK = marks.MarkKey(START_REFUSED, scope=marks.TASK_SCOPE, codec=marks.JSON_DICT, default_factory=dict)
API_SPEND_MARK = marks.MarkKey("api_spend", scope=marks.TASK_SCOPE, codec=marks.JSON_DICT, default=None)
TURN_LAUNCH_MARK = marks.MarkKey("turn_launch", scope=marks.TASK_SCOPE, codec=marks.JSON_DICT, default=None)
GATE_MARK = marks.MarkKey("gate", scope=marks.TASK_SCOPE, codec=marks.JSON_DICT, default=None)
CAP_WAIT_MARK = marks.MarkKey(CAP_WAIT, scope=marks.TASK_SCOPE, codec=marks.JSON_DICT, default=None)
CAP_OBSERVATION_MARK = marks.MarkKey("cap_observation", scope=marks.TASK_SCOPE, codec=marks.STR, default="")
CAP_REASSIGNED_MARK = marks.MarkKey(CAP_REASSIGNED, scope=marks.TASK_SCOPE, codec=marks.STR, default="")
HANDBACK_WAIT_MARK = marks.MarkKey(HANDBACK_WAIT, scope=marks.TASK_SCOPE, codec=marks.JSON_DICT, default=None)
GAVE_UP_REFED_MARK = marks.MarkKey(GAVE_UP_REFED, scope=marks.TASK_SCOPE, codec=marks.STR, default="")
QUOTA_ADMISSION_REQUIRED_MARK = marks.MarkKey(
    "quota_admission_required", scope=marks.TASK_SCOPE, codec=marks.STR, default=""
)
CHILDREN_MARK = marks.MarkKey("children", scope=marks.TASK_SCOPE, codec=marks.STR, default="")
LAUNCH_READINESS_HOLD_MARK = marks.MarkKey(
    "launch_readiness_hold", scope=marks.TASK_SCOPE, codec=marks.JSON_DICT, default=None
)
NEUROHUB_TEXT_RULE_MARK = marks.MarkKey("neurohub_text_rule", scope=marks.TASK_SCOPE, codec=marks.STR, default="")
NEUROHUB_WORK_RULE_MARK = marks.MarkKey("neurohub_work_rule", scope=marks.TASK_SCOPE, codec=marks.STR, default="")
WORKSPACE_SCOPE_MARK = marks.MarkKey("workspace_scope", scope=marks.TASK_SCOPE, codec=marks.JSON_DICT, default=None)
ADMISSION_NOTICE_MARK = marks.MarkKey(ADMISSION_NOTICE, scope=marks.TASK_SCOPE, codec=marks.JSON_DICT, default=None)
OWNERSHIP_LOSS_MARK = marks.MarkKey(OWNERSHIP_LOSS, scope=marks.TASK_SCOPE, codec=marks.JSON_DICT, default=None)
TURN_CAP_CARRY_MARK = marks.MarkKey(TURN_CAP_CARRY, scope=marks.TASK_SCOPE, codec=marks.JSON_DICT, default=None)
MOVED_NOTICE_MARK = marks.MarkKey(MOVED_NOTICE, scope=marks.TASK_SCOPE, codec=marks.JSON_DICT, default=None)
WORKSPACE_READY_HOLD_MARK = marks.MarkKey(
    "workspace_ready_hold", scope=marks.TASK_SCOPE, codec=marks.JSON_DICT, default=None
)
MET_WAKE_MARK = marks.MarkKey("met_wake", scope=marks.TASK_SCOPE, codec=marks.STR, default="")
RECHECK_WAKE_MARK = marks.MarkKey("recheck_wake", scope=marks.TASK_SCOPE, codec=marks.STR, default="")
TURN_WORK_MARK = marks.MarkKey("turn_work", scope=marks.TASK_SCOPE, codec=marks.STR, default="")
NO_OUTCOME_WINDOW_MARK = marks.MarkKey(NO_OUTCOME_WINDOW, scope=marks.TASK_SCOPE, codec=marks.JSON_DICT, default=None)
CONTEXT_ROTATE_KEY = marks.MarkKey(CONTEXT_ROTATE_MARK, scope=marks.TASK_SCOPE, codec=marks.JSON_DICT, default=None)
EDGE_REMOVED_PREFIX = marks.MarkKey("card_edge_user_removed", scope=marks.TASK_SCOPE, codec=marks.STR, default="")
CHECKOUT_PENDING_MARK = marks.MarkKey(CHECKOUT_PENDING, scope=marks.TASK_SCOPE, codec=marks.JSON_DICT, default=None)
REVIEW_GATE_HOLD_MARK = marks.MarkKey("review_gate_hold", scope=marks.TASK_SCOPE, codec=marks.ISO, default=None)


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


def make_adapter(agent: AgentConfig) -> Adapter:
    return adapters_registry.make_adapter(agent)


def make_alt_adapter(harness: str, spec: dict) -> Adapter:
    return adapters_registry.make_alt_adapter(harness, spec)


def session_env(extra: dict[str, str]) -> dict[str, str]:
    """Allowlisted environment: the runner's own secrets never reach a session."""
    env = {k: v for k, v in os.environ.items() if k in ENV_PASSTHROUGH or k.startswith("LC_")}
    env.update(extra)
    return env


def agent_env(agent: AgentConfig) -> dict[str, str]:
    return session_env(agent.env)


def _requires_release_confirmation(gate: dict) -> bool:
    """A refused admit can return a cleanup pin before it reports RES_ADMITTED."""
    return (isinstance(gate, dict) and bool(gate.get("RES_ID"))
            and (gate.get("RES_ADMITTED") == "1" or bool(gate.get("RECOVERY_BINDING"))
                 or bool(gate.get("RES_RELAY_SERVER_PIN")) or bool(gate.get("RES_RELAY_INTENT"))))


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
