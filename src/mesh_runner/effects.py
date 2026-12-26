"""What an attempt's state means for the rest of Mesh.

Other people and tools read a task, not the runner: the board shows a task's
runtime state, schedulers honour ``start_after``, dependency views follow
``blocks`` edges, and an agent asked for a decision only learns about it from
a task assigned to it. This module keeps those in step with the attempt:

- runtime state: ``working`` while a turn runs, ``waiting`` (with what it
  waits for) or ``stopped`` (human gate) while it waits, ``queued`` when woken;
  re-published every ``HEARTBEAT`` because Mesh treats it as stale after 15 min,
  cleared when the attempt closes;
- ``start_after``: only a time wait writes one (its time, with the evidence Mesh asks of an
  agent); cleared on wake. An event wait (pipeline, mr, merge, card, decision, blocking, queue)
  follows its event with no timer and writes nothing; a hold an older runner wrote for one is
  taken back the next time the wait is touched. Schedules are compared as instants (Mesh
  answers them in UTC, not as written); a clear refused with 409 is retried on a
  fresh read, and one that still fails is remembered in the store and retried on
  later ticks until it lands or the task carries another schedule;
- runtime state of tasks the agent holds but does not run (why they wait) is
  remembered in the runner's store, so a restart still clears it once the task
  is done, cancelled, in backlog or another agent's;
- ``card`` waits add a ``blocks`` edge to the awaited task, removed on wake;
- ``decision:@handle`` waits on another agent file one ``[decision]`` task
  assigned to it (a mention alone wakes nobody), retained until answered,
  superseded, or the source task ends; asked again within ``decision_reuse_hours``
  of filing, the same source and addressee reuse that task (the new question is
  a comment on it, a closed one is reopened unless an unmet ``blocks`` edge would
  hold it, then a new one is filed) instead of filing another; the same
  question again (``normalized_question``) is attached to its request with no
  comment and no reopen (``identical_no_reopen``); a repeat of any question
  already answered on that request (closed as done) never reopens it, not even
  after a re-check, and the asker is sent back with the answer reference;
  a person is asked by Mesh from the agent's ``❓ Blocking`` line, never here.

Every call is best effort: a failed side effect is logged and retried by the
next tick, it never changes the attempt's own state.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import logging
import re
import time
import uuid
from urllib.parse import unquote, urlsplit

from . import answer_desk, card_wait_reconcile, marks, outcome, queue_cleanup, runner_env
from .mesh import MeshClient, MeshError, automation_comment
from .blocking_path import BlockingPath, Budget

DIAGNOSTIC_TICK_SECONDS = 15.0
from .selection import StatusCategories, parse_time
from .store import OPEN, Attempt, Store, iso, now

log = logging.getLogger("mesh_runner")

HEARTBEAT = dt.timedelta(minutes=5)
CREATE_WINDOW = dt.timedelta(minutes=10)   # a lost create may still commit this long
SKIP_WRITES_PER_TICK = 20
SKIP_EVERY = dt.timedelta(minutes=2)
SKIP_EVALUATE = 40                      # tasks whose hold reason is read per pass
DECISION_REQUEST_LABEL = "decision-request"
DECISION_LABELS = [DECISION_REQUEST_LABEL, "pin-assignee", "owner-locked"]
ACCESS_REQUEST_LABEL = "access-request"
ACCESS_LABELS = [ACCESS_REQUEST_LABEL, "pin-assignee", "owner-locked", "runner:workspace-required"]
DECISION_OWNER = "_decision"          # source-task identity survives lane/attempt changes
DECISION_MARK = "decision_request"
DECISION_KEY = marks.MarkKey(DECISION_MARK, scope=marks.DECISION_SCOPE, codec=marks.JSON_DICT, default_factory=dict)
DECISION_RECENT_MARK = "decision_recent"   # store mark: requests filed per source, by recipient, for reuse
DECISION_RECENT_KEY = marks.MarkKey(
    DECISION_RECENT_MARK, scope=marks.DECISION_SCOPE, codec=marks.JSON_DICT, default_factory=dict
)
CLOSE_BLOCKED_MARK = "close_blocked_human"  # store mark on a request: its close was refused by a human gate
CLOSE_BLOCKED_KEY = marks.MarkKey(
    CLOSE_BLOCKED_MARK, scope=marks.DECISION_SCOPE, codec=marks.JSON_DICT, default_factory=dict
)
CLOSE_BLOCKED_RETRY = dt.timedelta(hours=6)  # a gate-refused close is retried this often unless the card changes
SKIP_MARK = "skip_state"                # store mark: the skip state this agent published on a task
SKIP_KEY = marks.MarkKey(SKIP_MARK, scope=marks.TASK_SCOPE, codec=marks.JSON, default=None)
SKIP_SEEDED_KEY = marks.MarkKey("skip_seeded", scope=marks.EFFECTS_SCOPE, codec=marks.STR, default="")
REVIEW_ASSIGNMENT_REASON = "Ожидает назначения независимого ревьюера"
SKIP_REVISION = "_task_updated_at"       # local deduplication metadata, never sent to Mesh
SKIP_SEED_DAYS = 30                     # first run with a store: tasks of this age may carry stale states
SKIP_CLEARS_PER_TICK = 10               # clears take at most this share of a pass's writes
SKIP_CLEAR_TRIES = 3                    # a clear that fails this often is given up (logged)
STATE_FIELDS = ("kind", "ref", "reason")
BACKLOG_BLOCKER = "blocked by a card in backlog: "
ACCESS_HELD = "capability held; waits for authenticated own-access recheck"   # access_recovery.REASON
EDGE_REMOVED_MARK = "card_edge_user_removed"   # store mark: a user deleted this lane's WAIT edge to <short target ref>
EDGE_DENIED_MARK = "edge_denied"        # store mark prefix: an edge this lane's key may not remove / add (HTTP 403)
EDGE_DENIED_PREFIX = marks.MarkKey(EDGE_DENIED_MARK, scope=marks.TASK_SCOPE, codec=marks.STR, default="")
UNSCHEDULE_MARK = "unschedule"          # store mark: a start_after this lane set and could not clear yet
UNSCHEDULE_KEY = marks.MarkKey(UNSCHEDULE_MARK, scope=marks.TASK_SCOPE, codec=marks.JSON_DICT, default=None)
UNSCHEDULE_TRIES = 2                    # clears per attempt when Mesh answers 409: one re-read, one retry
MIN_WHY = 10                            # Mesh: why must say what happens at the date
_URL = re.compile(r"https://[^\s<>\"'`]+")
_URL_TRAILING = ".,;:!?)]}>»*_"          # punctuation that ends a sentence, not the URL
EVIDENCE_MAX = 500                      # Mesh bounds event_ref, source, why and the clear reason to this
# Words Mesh refuses in an event_ref as "a retry or poll, not an external event" (domain.genericRetryWords)
GENERIC_RETRY_WORDS = frozenset({"retry", "retries", "poll", "polling", "backoff", "recheck", "timer",
                                 "reminder", "later", "followup"})
UNSCHEDULE_PER_PASS = 10                # pending clears retried per tick
UNSCHEDULE_RETRY = dt.timedelta(minutes=1)        # first retry of a pending clear; doubles
UNSCHEDULE_RETRY_MAX = dt.timedelta(minutes=30)
ORPHAN_CHECK = dt.timedelta(minutes=10)           # per task: how often a held task is checked for an orphan
_TRAILING_PUNCT = " \t.,;:!?…)]}>»\"'`*_~-—–"     # trailing characters a repeated question differs by


def is_ops_request(note: str) -> bool:
    """An explicit request to perform an operation, not a discussion of that operation.

    This only selects a work-card route; it grants no permission to perform the
    operation. Keep the vocabulary and the request position bounded: e.g. "should
    we restart?" and "is it safe to deploy?" still belong to the answer desk.
    """
    text = " ".join((note or "").split()).casefold()
    text = re.sub(r"^@[\w.-]+[,:]?\s*", "", text)
    if "?" in text and re.search(r"\b(?:or|или)\b", text):
        return False                       # choosing an operation is still a decision
    polite = (r"(?:(?:please|(?:can|could|would) you(?: please)?|"
              r"пожалуйста|прошу|нужно|необходимо|можешь|можете)(?:,?\s+))?")
    action = (r"(?:deploy|redeploy|install|restart|merge|"
              r"выкати(?:те|ть)?|выложи(?:те|ть)?|задеплой(?:те)?|задеплоить|"
              r"установи(?:те|ть)?|перезапусти(?:те|ть)?|"
              r"влей(?:те)?|влить|слей(?:те)?|слить)\b\s+\S")
    access = (r"(?:(?:grant|give)\s+(?:\S+\s+){0,4}access\b|"
              r"(?:выдай|выдайте|выдать|предоставь|предоставьте|предоставить)"
              r"\s+(?:\S+\s+){0,4}доступ\b)")
    migration = (r"(?:(?:run|apply)\s+(?:the\s+)?migration\b|"
                 r"(?:выполни(?:те|ть)?|примени(?:те|ть)?)\s+миграци[юи]\b)")
    return bool(re.match(polite + "(?:" + action + "|" + access + "|" + migration + ")", text))


def normalized_question(note: str, source_id: str = "") -> str:
    """A question as compared for "the same question again": case-folded, whitespace collapsed,
    trailing punctuation and trailing references to the asking task itself (``#<8hex>``, its
    uuid) removed. Other task references are content: "status of #A?" and "status of #B?" differ."""
    text = " ".join((note or "").split()).casefold()
    source = (source_id or "").casefold()
    refs = sorted({source, source[:8]} - {""}, key=len, reverse=True)
    own = (re.compile(r"[\s(\[]*(?:#|(?<![\w-]))(?:" + "|".join(map(re.escape, refs)) + r")$")
           if refs else None)
    while True:
        before = text
        text = text.rstrip(_TRAILING_PUNCT)
        if own is not None:
            text = own.sub("", text)
        if text == before:
            return text


def same_instant(a: str | None, b: str | None) -> bool:
    """Two start_after values name the same moment. Mesh answers them in UTC with its own
    sub-second precision (``...132Z``) whatever the runner wrote (``...132+00:00``, or an
    agent's ``+03:00``): text is never compared, parsed instants are."""
    ta, tb = parse_time(a), parse_time(b)
    if ta is None or tb is None:
        return False
    # both sides cut to milliseconds, the precision Mesh keeps; a schedule set a moment
    # apart by someone else is a different instant and is never taken for ours
    return ta.replace(microsecond=ta.microsecond // 1000 * 1000) == tb.replace(microsecond=tb.microsecond // 1000 * 1000)


def own_schedule(start_after: str | None, wait: dict | None) -> bool:
    """``start_after`` is the schedule this wait set: the one Mesh confirmed, or the one whose
    answer was lost but may have committed (``scheduled_maybe``)."""
    w = wait or {}
    return any(same_instant(start_after, v) for v in (w.get("scheduled"), w.get("scheduled_maybe")) if v)


def schedule_receipt(answer) -> str:
    """The ``start_after_receipt_id`` Mesh shows in an answer (a task, or ``{"task": ...}``); "" if none."""
    t = answer.get("task", answer) if isinstance(answer, dict) else None
    rid = t.get("start_after_receipt_id") if isinstance(t, dict) else None
    return str(rid) if rid else ""


def wait_schedules(wait: dict | None) -> list[tuple[str, str]]:
    """The schedules a wait wrote, as (instant, receipt): the confirmed one with the receipt Mesh gave
    it (``scheduled_receipt``, "" from an older runner), and one whose answer was lost (no receipt)."""
    w = wait or {}
    return [(v, r) for v, r in ((w.get("scheduled"), w.get("scheduled_receipt") or ""),
                                (w.get("scheduled_maybe"), "")) if v]


def same_schedule(task: dict | None, instant: str | None, receipt: str | None = "") -> bool:
    """The card's start_after is the schedule written as ``instant`` with ``receipt``: the same moment
    and, when both the write and the card name a receipt, the same receipt. Mesh keeps the receipt
    while the date stays and gives a new one to a new write, so a date someone set again for the
    same moment is theirs; a write whose receipt is unknown (an older runner, a lost answer) is
    matched by the moment alone."""
    t = task or {}
    if not same_instant(t.get("start_after"), instant):
        return False
    current = t.get("start_after_receipt_id")
    return not receipt or not current or str(current) == str(receipt)


def own_schedule_of(task: dict | None, wait: dict | None) -> bool:
    """The card's start_after is the schedule this wait set (``same_schedule``)."""
    return any(same_schedule(task, v, r) for v, r in wait_schedules(wait))


def _marked_schedules(value: str) -> list[tuple[str, str]]:
    """The (instant, receipt) pairs an ``UNSCHEDULE_MARK`` keeps; a mark of an older runner names
    instants only (no receipt: matched by the moment)."""
    try:
        data = json.loads(value)
        kept, receipts = data.get("scheduled") or [], data.get("receipts") or {}
    except (ValueError, AttributeError):
        return []
    kept = [kept] if isinstance(kept, str) else [str(v) for v in kept]
    receipts = receipts if isinstance(receipts, dict) else {}
    return [(v, str(receipts.get(v) or "")) for v in kept]


def _error_code(e: MeshError) -> str:
    """Mesh's machine-readable ``error_code`` of a refusal ('' when it sent none)."""
    return str(e.body.get("error_code") or e.body.get("code") or "") if isinstance(e.body, dict) else ""


def _event_ref(kind: str, ref: str) -> str:
    """A stable name for what a wait awaits, shaped for Mesh's check: at most 500 characters and no
    word that names a timer (``retry``, ``poll``, ``timer`` ...; Mesh splits on non-alphanumerics). A
    reference holding one of those words (a project called ``retry-service``) is replaced by a digest
    of itself: still stable, still unique per target."""
    text = re.sub(r"[^a-z0-9]+", "-", f"{kind}-{ref}".casefold()).strip("-")
    if set(text.split("-")) & GENERIC_RETRY_WORDS:
        text = f"{kind}-{hashlib.sha1(str(ref).encode()).hexdigest()[:12]}"
    return text[:EVIDENCE_MAX]


def _asked_at(posted, floor: str) -> str:
    """When a question reached its addressee: the later of ``floor`` (taken right before the
    write that carries it) and the Mesh time of the request card or comment written. Only an
    addressee comment after this instant answers it. The wait's own declaration time is earlier
    and would count a comment written before the question was put; the later of the two clocks
    errs towards asking again, never towards a send-back."""
    at = posted.get("created_at") if isinstance(posted, dict) else None
    server, local = parse_time(at), parse_time(floor)
    return at if server and (local is None or server > local) else floor


# ------------------------------------------------------- operational constraints
# Additive contract v1: the producer names the
# reason, who lifts it and the exact existing event, per observation. It adds no wait
# mechanism: wake.predicate / ref / target copy what the wait record already holds.
CONSTRAINT_ID_MAX = 128
_CI_FROM_STATUS = {"manual": "manual_required", "waiting_for_resource": "capacity"}


def _cid(*parts: str) -> str:
    text = ":".join(p for p in parts if p)
    return text if len(text) <= CONSTRAINT_ID_MAX else f"{parts[0]}:{hashlib.sha1(text.encode()).hexdigest()[:16]}"


def _constraint(cls: str, code: str, cid: str, source: str, *, actor: dict | None = None,
                predicate: str = "unknown", ref: str | None = None, target: dict | None = None,
                observed_at: str | None = None, params: dict | None = None, reason: str | None = None,
                ci: dict | None = None) -> dict:
    """One constraint. ``observed_at`` left out is stamped by ``Effects._put`` at write time (a
    state the runner re-observes every pass); a value given is the real observation moment and is
    never refreshed by a heartbeat. ``next_actor`` is unknown unless the wait names who acts."""
    out: dict = {"id": cid, "class": cls, "reason_code": code,
                 "next_actor": actor or {"kind": "unknown"},
                 "wake": {"predicate": predicate}, "source": {"kind": source}}
    if ref:
        out["wake"]["ref"] = ref[:300]
    if target:
        out["wake"]["target"] = target
    if observed_at:
        out["observed_at"] = observed_at
    if params:
        out["reason_params"] = params
    if reason:
        out["reason"] = reason[:500]
    if ci:
        out["ci"] = ci
    return out


def _wake_target(kind: str, target: str, w: dict, until: str | None) -> dict | None:
    """The typed-wait fields copied from its durable record."""
    out: dict = {}
    if kind == "result":
        return dict(w.get("result_binding") or {}) or None
    if kind == "shared_result":
        return {"disclosure_id": w.get("disclosure_id"),
                "shared_result_binding": dict(w.get("shared_result_binding") or {})}
    if kind in ("pipeline", "mr", "merge"):
        out["provider"] = "gitlab"
        sep = "#" if kind == "pipeline" else "!"
        project, _, number = str(target).rpartition(sep)
        if project and number.isdigit():
            out["project_path"] = project[:300]
            out["pipeline_id" if kind == "pipeline" else "mr_iid"] = int(number)
    contract = w.get("ci_change") if isinstance(w.get("ci_change"), dict) else {}
    if contract.get("predicate"):
        out["until"] = str(contract["predicate"])
    if contract.get("jobs"):
        out["required_jobs"] = [str(j)[:100] for j in contract["jobs"]][:16]
    if until:
        out["until_at"] = until
    return out or None


def wait_constraints(a: Attempt, until: str | None = None) -> list[dict]:
    """Constraints of a waiting attempt: its own declared wait (local_wait, never folded into a
    Mesh dependency) and, only when GitLab itself reported the awaited pipeline as manual or
    waiting for a runner, a ci_capacity one. Scope and position are provider evidence this runner
    does not hold, so they stay absent; a lane position is never a CI position."""
    w = a.wait or {}
    kind, target = w.get("kind"), str(w.get("target") or "")
    if kind not in ("card", "result", "shared_result", "pipeline", "mr", "merge", "decision", "time"):
        return []
    since = w.get("since") if parse_time(w.get("since")) else None
    actor = {"kind": "agent", "name": str(w["handle"])[:100]} if kind == "decision" and w.get("handle") else None
    ref = f"card:#{target}" if kind == "card" else (target or None)
    out = [_constraint("local_wait", f"wait_{kind}", _cid("wait", kind, target or "-"), "runner_wait", actor=actor,
                       predicate=kind, ref=ref, target=_wake_target(kind, target, w, until), observed_at=since,
                       params={"target": target[:100]} if target else None)]
    if kind in ("pipeline", "mr", "merge"):
        seen = w.get("seen") if isinstance(w.get("seen"), dict) else {}
        status = str(seen.get("pipeline") or str(seen.get("mr_pipeline") or "").rpartition(":")[2])
        if status in _CI_FROM_STATUS:
            out.append(_constraint(
                "ci_capacity", "ci_" + _CI_FROM_STATUS[status], _cid("ci", kind, target), "gitlab",
                predicate=kind, ref=target, target=_wake_target(kind, target, w, until), observed_at=since,
                ci={"state": _CI_FROM_STATUS[status], "provider": "gitlab"}))
    return out


def runtime_state(a: Attempt, lane: str, *, hold_reason: str = "") -> dict | None:
    """The runtime_state a task shows for this attempt (Mesh's vocabulary)."""
    if a.wait.get("review_handoff_receipt"):
        return None
    if a.state in ("starting", "running", "unknown"):
        return {"kind": "working", "lane": lane}
    if a.state == "ready":
        if hold_reason:
            return skip_state(hold_reason, lane) or {"kind": "stopped", "reason": hold_reason[:200]}
        return {"kind": "queued", "lane": lane}
    if a.state != "waiting":
        return None
    w = a.wait
    kind = w.get("kind")
    if kind == "blocking":
        return {"kind": "stopped", "reason_code": "human_gate", "reason": "waits for a human answer"}
    if kind == "manual":
        return {"kind": "stopped", "reason": "waits for manual input"}
    if kind == "card":
        out = {"kind": "waiting", "ref": f"card:#{w.get('target')}"}
    elif kind == "result":
        out = {"kind": "waiting", "ref": f"result:{w.get('target')}"}
    elif kind == "shared_result":
        out = {"kind": "waiting", "ref": f"shared_result:{w.get('disclosure_id')}"}
    elif kind in ("pipeline", "mr"):
        out = {"kind": "waiting", "ref": f"{kind}:{w.get('target')}"}
    elif kind == "merge":
        out = {"kind": "waiting", "ref": f"mr:{w.get('target')}"}
    elif kind == "decision":
        out = {"kind": "waiting", "ref": f"decision:@{w.get('handle')}" if w.get("handle") else "time"}
    elif kind == "time":
        out = {"kind": "waiting", "ref": "time"}
    else:
        return None
    until = parse_time(w.get("until"))
    if until and until > now() + dt.timedelta(seconds=30):   # Mesh refuses until < since (= now): never in the past
        out["until"] = w["until"]
    if constraints := wait_constraints(a, out.get("until")):
        out["constraints"] = constraints
    return out


def _stopped(code: str, reason: str) -> dict:
    return {"kind": "stopped", "reason_code": code, "reason": reason}


def skip_state(reason: str, lane: str) -> dict | None:
    """The runtime_state a task the agent does not start shows for ``reason``
    (AgentRunner.hold_reason's vocabulary). None = show nothing."""
    r = reason or ""
    if r == REVIEW_ASSIGNMENT_REASON:
        return {"kind": "waiting", "reason_code": "awaiting_reviewer_assignment", "reason": r}
    if r.startswith(BACKLOG_BLOCKER):
        # nobody feeds backlog: without a word the task would wait forever, silently
        return {"kind": "waiting", "ref": f"card:#{r[len(BACKLOG_BLOCKER):].split(',')[0].strip()}",
                "reason_code": "blocker_in_backlog", "reason": "blocked by a card in backlog: nobody picks it up"}
    if r.startswith("blocked by "):
        return {"kind": "waiting", "ref": f"card:#{r[len('blocked by '):].split(',')[0].strip()}"}
    if r.startswith("start_after "):
        until = parse_time(r[len("start_after "):])
        out = {"kind": "waiting", "ref": "time"}
        if until and until > now() + dt.timedelta(seconds=30):   # never in the past for the server
            out["until"] = iso(until)
        return out
    if r in ("waiting for a human decision", "waits for a human decision",
             "gate: waiting for a human decision", "gate: waits for a human decision"):
        return _stopped("human_gate", "waits for a human decision")
    if r == "checked out by another writer":
        return _stopped("checked_out_elsewhere", "checked out by another writer")
    if r == "supervised task":
        return _stopped("supervised_todo", "supervised: waits for a human to start it")
    if r.startswith("label park") or r.startswith("label park:"):
        return _stopped("park", "explicitly parked")
    if r.startswith("umbrella") or r.startswith("parent waits on"):
        return _stopped("umbrella", "epic: waits for child cards")
    if r.startswith("review: just sent"):
        return _stopped("review_cooldown", "just sent to review")
    if r.startswith("review: already reviewed"):
        out = _stopped("review_refeed_hold", "already reviewed; waits for a new comment")
        if "(DO-NOT-SHIP)" in r:
            # rejected on the verdict: only a new commit or comment moves it, never a retry
            out["constraints"] = [_constraint(
                "review_rejection", "review_do_not_ship", "review:verdict", "review_verdict",
                actor={"kind": "agent", "name": "author"}, predicate="comment",
                reason="review verdict DO-NOT-SHIP; waits for a fix or a new comment")]
        return out
    if r == ACCESS_HELD:
        return {"kind": "stopped", "reason": "capability held; waits for authenticated own-access recheck",
                "constraints": [_constraint(
                    "expired_authority", "capability_held", "authority:capability", "access_recovery",
                    reason="capability held; waits for an authenticated own-access recheck")]}
    if r.startswith("review: the agent's own work"):
        return {"kind": "stopped", "reason": "waits for someone else to review it"}
    if r.startswith("waiting for new input after "):
        return {"kind": "waiting", "reason": r[:200]}
    if r.startswith(("failed recently", "backing off", "daily turn budget spent")):
        return {"kind": "stopped", "reason": r[:200]}
    if r.startswith("gate: "):
        return {"kind": "stopped", "reason": r[len("gate: "):][:200]}
    if r == "paused":
        return _stopped("pause", "operator pause")
    if r == "dependencies unreadable (403)":
        # held until a blocker it cannot see closes: say so, or it waits without a word
        return {"kind": "waiting", "reason_code": "dependencies_unreadable",
                "reason": "blocker card is not readable by this agent",
                "constraints": [_constraint("write_acl", "dependencies_unreadable", "acl:dependencies", "mesh_acl",
                                            reason="a blocker card is not readable by this agent")]}
    if r.startswith("label ") and r.endswith(" missing"):
        return _stopped("outside_lane_scope", "outside this agent's scope")
    if r.startswith("repository preflight: "):
        # held until an operator adds the repository to this lane, or the card's merge request links change
        return _stopped("outside_lane_scope", ("the card's repository is not in this agent's configuration ("
                                               + r[len("repository preflight: "):] + ")")[:200])
    return None                                # a transient read error etc.: say nothing


def _same(shown: dict, published: dict) -> bool:
    """The state on the task is the one published (a code the server refused is absent)."""
    if shown.get("reason_code") and shown["reason_code"] != published.get("reason_code"):
        return False
    return all((shown.get(k) or None) == (published.get(k) or None) for k in STATE_FIELDS)


class Effects:
    def __init__(self, mesh: MeshClient, cats: StatusCategories, lane: str, enabled: bool = True,
                 store: Store | None = None, decision_metadata_recipients: tuple[str, ...] = (),
                 answer_marker: bool = False, decision_reuse_hours: float = 0.0,
                 identical_no_reopen: bool = False):
        self.mesh, self.cats, self.lane, self.enabled = mesh, cats, lane, enabled
        # the same question again (normalized_question) is attached to its request: no new card,
        # no reopen, no repeat comment
        self.identical_no_reopen = identical_no_reopen
        self.answer_marker = answer_marker     # decision_wake = "answer": the request says how to answer
        # a request filed for a source and addressee this recently is reused for a new question; None = never
        self.reuse_window = dt.timedelta(hours=decision_reuse_hours) if decision_reuse_hours > 0 else None
        self.store = store
        self._blocking_path = BlockingPath(mesh, store, lane)
        self._decision_metadata_recipients = frozenset(decision_metadata_recipients)
        self.agent_id = ""                    # set by the runner once it knows who it is
        self.desk = None                      # answer_desk.AnswerDesk: questions its lanes answer without a card
        self._published: dict[str, tuple[dict, dt.datetime]] = {}
        self._failed_put: dict[str, dt.datetime] = {}
        self._agents: dict[str, dict] = {}
        self._agents_at: dt.datetime | None = None
        self._refused_codes: set[str] = set()   # reason codes this Mesh does not know (yet)
        self._skipped: dict[str, dict | None] = {}   # tasks whose state publish_skips owns -> what it wrote
        self._skipped_loaded = store is None
        self._clear_cursor = ""               # clears go round, not from the same first tasks every pass
        self._clear_fails: dict[str, int] = {}
        self._decision_checked: dict[str, dt.datetime] = {}
        self._decision_cursor = ""
        self._close_blocked: dict[str, dict] = {}   # request id -> gate-refused close, when there is no store
        self._unschedule_due: dict[str, tuple[dt.datetime, dt.timedelta]] = {}   # task -> (next try, step)
        self._orphan_checked: dict[str, dt.datetime] = {}
        self._edges_denied: set[tuple[str, str]] = set()     # memory of 403 edge operations when there is no store

    def _marks(self) -> marks.MarkStore:
        return marks.MarkStore(self.store, agent=self.lane)

    def _stamp(self, state: dict) -> dict:
        """A constraint with no observation time of its own is observed now (the runner
        re-reads it every pass); one with a time keeps it, so a heartbeat never freshens it."""
        cs = state.get("constraints")
        if not cs:
            return state
        at = iso(now())
        return {**state, "constraints": [c if c.get("observed_at") else {**c, "observed_at": at} for c in cs]}

    def _put(self, task_id: str, state: dict) -> None:
        """PUT a runtime state. A Mesh that does not know a reason code refuses the
        whole write (422 on ``reason_code``): the state goes out without the code,
        its reason text says the same. A refused ``constraints`` list (422 naming a
        ``constraints[...]`` field) is dropped the same way: the base state still goes out."""
        state = self._stamp(state)
        code = state.get("reason_code")
        body = {k: v for k, v in state.items() if k != "reason_code"} if code in self._refused_codes else state
        try:
            self.mesh.put_runtime_state(task_id, body)
        except MeshError as e:
            field = e.body.get("field") if isinstance(e.body, dict) else None
            if e.status == 422 and str(field or "").startswith("constraints") and "constraints" in body:
                log.warning("%s: Mesh refused constraints on #%s (%s); publishing without them", self.lane, task_id[:8], field)
                self.mesh.put_runtime_state(task_id, {k: v for k, v in body.items() if k != "constraints"})
                return
            if not (code and body is state and e.status == 422 and field in (None, "reason_code")):
                raise
            self._refused_codes.add(code)
            log.info("%s: Mesh does not know reason code %s; publishing without it", self.lane, code)
            self.mesh.put_runtime_state(task_id, {k: v for k, v in state.items() if k != "reason_code"})

    # ------------------------------------------------------------- skip memory
    def _load_skipped(self) -> None:
        """What earlier runs published (the store), and once per store the tasks an
        older runner may have left a state on without remembering it."""
        if self._skipped_loaded:
            return
        self._skipped_loaded = True
        mark_store = self._marks()
        for task_id in mark_store.marked_tasks(SKIP_KEY):
            entry = mark_store.get_entry(SKIP_KEY, task_id)
            self._skipped[task_id] = entry.value if entry is not None else None
        if not mark_store.is_set(SKIP_SEEDED_KEY):
            for task_id in self.store.tasks_seen(self.lane, now() - dt.timedelta(days=SKIP_SEED_DAYS)):
                if task_id not in self._skipped:      # unknown: checked before clearing
                    self._skipped[task_id] = None
                    # kept like a published one, so a restart resumes the sweep where it stopped
                    mark_store.set(SKIP_KEY, None, task_id)
            mark_store.set(SKIP_SEEDED_KEY, iso())

    def _remember(self, task_id: str, state: dict | None) -> None:
        if self._skipped.get(task_id, False) == state:
            return
        self._skipped[task_id] = state
        if self.store is not None and state is not None:
            self._marks().set(SKIP_KEY, state, task_id)

    def _forget(self, task_id: str) -> None:
        self._clear_fails.pop(task_id, None)
        if self._skipped.pop(task_id, False) is not False and self.store is not None:
            self._marks().clear(SKIP_KEY, task_id)

    def _clear_skip(self, task_id: str, published: dict | None) -> bool:
        """Clear a skip state this agent wrote on a task it no longer holds; True when
        nothing of it is left to clear. A state someone else wrote since (another
        lane, the task's new owner) is left alone. ``published`` None: written by an
        older run that did not remember it; cleared only where no other agent owns
        the task now."""
        try:
            task = self.mesh.task(task_id)
            task = task.get("task", task) if isinstance(task, dict) else {}
        except MeshError as e:
            if e.status == 403:                # not readable to this agent any more: whose it is is unknown
                return self.clear_state(task_id) if published is not None else True
            if e.status not in (404, 410):
                return False                   # unknown now: try again next pass (a few times)
            return self.clear_state(task_id)   # gone: the plain clear
        if "runtime_state" in task:            # a Mesh that shows the state: look before clearing
            shown = task.get("runtime_state") or {}
            if not shown or shown.get("source") == "checkout":
                return True                    # nothing written to clear
            if shown.get("lane") not in (None, "", self.lane):
                return True                    # another lane's
            if published is not None and not _same(shown, published):
                return True                    # rewritten since by someone else
            if published is None and not self._unowned(task):
                return True
        elif published is None:
            return True                        # cannot tell whose it is: never guess
        return self.clear_state(task_id)

    def _unowned(self, task: dict) -> bool:
        """No other agent works on this task now: closed, in backlog, or this agent's."""
        try:
            if self.cats.category(task) in ("done", "cancelled", "backlog"):
                return True
        except MeshError:
            return False
        assignee = task.get("assignee_id") or (task.get("assignee") or {}).get("id")
        return bool(self.agent_id) and assignee == self.agent_id

    # ------------------------------------------------------------- runtime state
    def publish(self, attempts: list[Attempt], holds: dict[str, str] | None = None) -> None:
        if not self.enabled:
            return
        self.reconcile_decisions()
        self.retry_unschedules()
        current = now()
        tick_deadline = time.monotonic() + DIAGNOSTIC_TICK_SECONDS
        for a in attempts:
            hold_reason = (holds or {}).get(a.id) or (holds or {}).get(a.task_id) or ""
            desired = runtime_state(a, self.lane, hold_reason=hold_reason)
            if desired is not None and a.state == "waiting" and a.wait.get("kind") == "card":
                # A budget per card: one shared 3 s budget starved every card
                # after the first uncached ones. The tick cap bounds the total.
                if time.monotonic() < tick_deadline:
                    budget = Budget()
                    budget.deadline = min(budget.deadline, tick_deadline)
                    desired["reason"] = self._blocking_path.resolve(a, budget)
            prev = self._published.get(a.task_id)
            if desired is None:
                continue
            if prev and prev[0] == desired and current - prev[1] < HEARTBEAT:
                continue
            failed = self._failed_put.get(a.task_id)
            if failed and current - failed < HEARTBEAT:
                continue                       # back off after a refused write
            try:
                self._put(a.task_id, desired)
                self._published[a.task_id] = (desired, current)
                self._failed_put.pop(a.task_id, None)
            except MeshError as e:
                self._failed_put[a.task_id] = current
                log.warning("%s: runtime-state #%s: %s", self.lane, a.task8, e)

    def publish_skips(self, states: dict[str, dict], keep: set[str] = frozenset(),
                      budget: int = SKIP_WRITES_PER_TICK) -> None:
        """Runtime state for tasks the agent holds but does not run (why they
        wait). Clears the ones it published earlier that are neither skipped any
        more nor in ``keep`` (a task whose reason could not be read this time
        keeps its last state instead of flapping). Real changes and clears are
        written before heartbeat refreshes; at most ``budget`` writes. What it
        published is kept in the store, so a restart does not forget to clear it."""
        if not self.enabled:
            return
        self._load_skipped()
        current = now()
        pending = sorted(t for t in self._skipped if t not in states and t not in keep)
        at = next((i for i, t in enumerate(pending) if t > self._clear_cursor), 0)
        clears = min(budget, SKIP_CLEARS_PER_TICK)     # the rest of the pass is for publishing
        for task_id in pending[at:] + pending[:at]:
            if clears <= 0:
                break
            clears -= 1
            budget -= 1
            self._clear_cursor = task_id
            if self._clear_skip(task_id, self._skipped[task_id]):
                self._forget(task_id)
                continue
            fails = self._clear_fails.get(task_id, 0) + 1
            self._clear_fails[task_id] = fails
            if fails >= SKIP_CLEAR_TRIES:
                log.warning("%s: runtime-state clear #%s failed %d times; given up", self.lane, task_id[:8], fails)
                self._forget(task_id)
        if budget <= 0:
            return
        changed, stale = [], []
        for task_id, desired in states.items():
            if SKIP_REVISION in desired and self._skipped.get(task_id) == desired:
                continue                       # unchanged task; this wait needs no heartbeat
            prev = self._published.get(task_id)
            failed = self._failed_put.get(task_id)
            if failed and current - failed < HEARTBEAT:
                continue                       # back off after a refused write
            if not prev or prev[0] != desired:
                changed.append(task_id)
            elif current - prev[1] >= HEARTBEAT:
                stale.append(task_id)
            else:
                self._remember(task_id, desired)
        for task_id in changed + stale:
            if budget <= 0:
                return
            budget -= 1
            try:
                state = states[task_id]
                self._put(task_id, {k: v for k, v in state.items() if k != SKIP_REVISION})
                self._published[task_id] = (state, current)
                self._remember(task_id, state)
                self._failed_put.pop(task_id, None)
            except MeshError as e:
                self._failed_put[task_id] = current
                log.warning("%s: runtime-state #%s: %s", self.lane, task_id[:8], e)

    def taken(self, task_id: str) -> None:
        """An attempt owns this task's state from now on."""
        if self.enabled:
            self._load_skipped()
        self._forget(task_id)

    def clear_working_state(self, task_id: str) -> None:
        """After a handoff, clear only this lane's explicit working state, including after restart."""
        if not self.enabled:
            return
        try:
            task = self.mesh.task(task_id)
        except (MeshError, OSError):
            return
        shown = task.get("task", task).get("runtime_state") or {}
        if shown.get("source") == "explicit" and shown.get("lane") == self.lane and shown.get("kind") == "working":
            self.clear_state(task_id)

    def clear_state(self, task_id: str) -> bool:
        """True when the state is gone (cleared now, or nothing to clear)."""
        if not self.enabled:
            return True
        try:
            self.mesh.delete_runtime_state(task_id)
        except MeshError as e:
            if e.status not in (404, 410):
                log.warning("%s: runtime-state clear #%s: %s", self.lane, task_id[:8], e)
                return False
        self._published.pop(task_id, None)
        return True

    # ------------------------------------------------------------- waits
    def on_wait(self, a: Attempt, task: dict, wait: dict, me: dict) -> None:
        """Called once when an attempt starts waiting; mutates ``wait`` bookkeeping."""
        if not self.enabled:
            return
        wait["fx"] = True                   # effects applied; a wait without it predates them
        kind = wait.get("kind")
        if kind == "time" and wait.get("until"):
            self._schedule(a, wait, wait["until"])
        else:
            self._drop_event_hold(a, wait)
        # A typed card wait whose receipt says Mesh made the edge for it binds that edge as its own;
        # anything else (a marker wait, an edge a person or another agent made) takes the old path.
        if kind == "card" and not self._bind_wait_edge(wait) and not wait.get("server_observed"):
            self._add_edge(a, wait)
        if kind == "decision" and wait.get("handle"):
            if wait.get("decision_request_id") and not self._typed_question(a, wait):
                return                      # the question could not be read: adopt() retries
            if self._existing_answer(a, task, wait, me):
                return                      # the exact recipient already answered this question
            if self._deliver_to_addressee_card(a, wait, me):
                return                      # an order for the addressee's own live card: asked there
            access = False
            if is_ops_request(wait.get("question") or wait.get("note") or ""):
                try:
                    access = self._access_request(wait, self._resolve_agent(wait["handle"], me) or {})
                except MeshError as e:
                    wait["fx"] = False
                    log.warning("%s: operation request #%s: recipient lookup HTTP %s", self.lane, a.task8,
                                e.status)
                    return
            if (not access and not wait.get("names_addressee_card")
                    and answer_desk.defer(self.desk, self, a, task, wait, me)):
                return                      # the addressee's answer desk takes it; adopt() files the card if not
            # ``ask_agent`` records the question on Mesh, but its comment wakes nobody and no queue
            # shows the addressee an open request: the request card is still what starts the addressee
            self._file_decision(a, task, wait, me)
            if wait.get("decision_request_id") and wait.get("fx"):
                wait["ask_filed"] = True

    def _typed_question(self, a: Attempt, wait: dict) -> bool:
        """Put the words of an ``ask_agent`` question on its wait. The typed wait carries only
        ``asked <agent>``; the question is in the comment Mesh wrote for the request (its metadata
        names the request). True when the wait holds the question; a failed or empty read leaves
        ``fx`` off so the wait is adopted again."""
        if wait.get("question"):
            return True
        rid = str(wait["decision_request_id"])
        try:
            comments = self.mesh.comments_all(a.task_id)
        except MeshError as e:
            wait["fx"] = False
            log.warning("%s: decision request #%s: question read HTTP %s", self.lane, a.task8, e.status)
            return False
        asked = next((c for c in reversed(comments)
                      if str((c.get("metadata") or {}).get("decision_request_id") or "") == rid
                      and (c.get("metadata") or {}).get("command") == "ask_agent"), None)
        if asked is None:
            wait["fx"] = False
            log.warning("%s: decision request #%s: no ask_agent comment names request %s", self.lane, a.task8,
                        rid[:8])
            return False
        head, _, text = (asked.get("body") or "").partition("\n\n")
        question = " ".join((text or head).split())
        handle = str(wait.get("handle") or "").lstrip("@")
        wait["question"] = question
        wait["asked_note"] = wait.get("note") or ""
        # the shape a marker question has: what the request card quotes and what a repeat is compared by
        wait["note"] = question
        wait["line"] = f"⏳ WAIT decision:@{handle}: {question}"
        return True

    def adopt(self, a: Attempt, task: dict, wait: dict, me: dict) -> bool:
        """Apply on_wait to a wait that began while effects were off (an older runner,
        or mesh_effects=false): its addressee was never asked and nothing is scheduled.
        True when it did so."""
        if not self.enabled or (wait.get("fx") and not self._typed_ask_unfiled(wait)):
            return False
        if answer_desk.waiting(self.desk, self, a, wait):
            return False
        self.on_wait(a, task, wait, me)
        return True

    @staticmethod
    def _typed_ask_unfiled(wait: dict) -> bool:
        """An ``ask_agent`` wait whose addressee was never given a request card: parked by a runner
        that left the asking to Mesh, which delivers nothing."""
        return bool(wait.get("kind") == "decision" and wait.get("handle") and wait.get("decision_request_id")
                    and not wait.get("request") and not wait.get("ask_filed"))

    def renew(self, a: Attempt, wait: dict) -> None:
        """Nothing is renewed: an event wait writes no hold. What an older runner wrote for one
        (a rolling horizon) is taken back here, the first time the wait is touched."""
        if self.enabled and wait.get("kind") != "time":
            self._drop_event_hold(a, wait)

    def _drop_event_hold(self, a: Attempt, wait: dict) -> None:
        """An event wait follows its event without a timer: a start_after this
        wait still carries from an older runner is cleared through compare-clear, only if Mesh shows
        exactly that instant."""
        if wait.get("scheduled") or wait.get("scheduled_maybe"):
            self._end_schedule(a, wait)

    def on_end(self, a: Attempt, wait: dict, why: str, *, close_request: bool = False) -> None:
        """Undo scheduling/edges on every wake; an observation is not an answer."""
        if not self.enabled or not wait:
            return
        self._retain_legacy_decision(a, wait)
        if wait.get("scheduled") or wait.get("scheduled_maybe"):
            self._end_schedule(a, wait)
        if not wait.get("edge") and self._legacy_typed_card_wait(wait):
            self._adopt_wait_edge(a, wait)
        if wait.get("edge") and wait.get("edge_owner_wait"):
            self._end_wait_edge(a, wait)
        elif wait.get("edge"):
            if self._edge_denied(a.task_id, "del:" + wait["edge"]):
                wait.pop("edge", None)         # a denial is permanent for this key: not asked again
            else:
                try:
                    if self._edge_still_ours(a, wait):
                        self.mesh.delete_dependency(a.task_id, wait["edge"])
                    wait.pop("edge", None)
                except MeshError as e:
                    if e.status == 403:
                        self._deny_edge(a.task_id, "del:" + wait["edge"])
                        wait.pop("edge", None)
                    log.warning("%s: edge #%s: %s%s", self.lane, a.task8, e,
                                "; not removable by this lane, not retried" if e.status == 403 else "")
        wait.pop("observe_edge", None)          # a read-only watch ends with the wait; the edge is untouched
        if close_request and wait.get("kind") in ("decision", "blocking"):
            active = self._decision(a.task_id)
            if active:
                self._end_decision(a.task_id, active, "awaited answer received")
                if active.get("state") == "closed":
                    wait.pop("request", None)
            elif wait.get("request"):
                self._close_decision(wait, why)

    # ------------------------------------------------------------- helpers
    def _schedule(self, a: Attempt, wait: dict, when: str) -> None:
        """Hold the task until ``when`` on the server. Mesh takes an agent's start_after only with
        ``start_after_evidence`` (event_ref, source, why); a refusal is logged once for this wait
        and is not repeated by ``renew``: the wait itself stays local to the runner."""
        evidence = self.start_after_evidence(a, wait, when)
        if evidence is None:
            if not wait.get("schedule_skipped"):
                wait["schedule_skipped"] = "no https source for the evidence"
                log.info("%s: schedule #%s: not written, Mesh needs an https source for start_after_evidence "
                         "and its URL is not https; the wait stays local", self.lane, a.task8)
            return
        try:
            answer = self.mesh.patch_task(a.task_id, {"start_after": when, "start_after_evidence": evidence})
            wait["scheduled"] = when
            # the write's identity: a date set again for the same moment by someone else is not ours
            if receipt := schedule_receipt(answer):
                wait["scheduled_receipt"] = receipt
            else:
                wait.pop("scheduled_receipt", None)
            wait.pop("scheduled_maybe", None)
            wait.pop("schedule_skipped", None)
            self._forget_unschedule(a.task_id)     # the lane owns the task's schedule again
        except MeshError as e:
            if e.status == 0 or e.status >= 500:
                # the answer was lost, the write may have committed: remember it so the end
                # of the wait still takes it back (only if Mesh shows exactly this instant)
                wait["scheduled_maybe"] = when
            elif e.status == 422:
                # a refusal of this evidence repeats on every try: say it once, keep the wait local
                wait["schedule_skipped"] = _error_code(e) or "refused"
            log.warning("%s: schedule #%s: %s", self.lane, a.task8, e)

    def start_after_evidence(self, a: Attempt, wait: dict, when: str) -> dict | None:
        """What Mesh asks of an agent's start_after (docs/api/typed-outcomes.md, "start_after"), for
        a time wait: ``event_ref`` names the awaited moment, ``source`` is the first https URL in the
        agent's WAIT line (the external event's source) or else the card's own URL, ``why`` is the
        WAIT line. None when no https source can be built."""
        line = " ".join(str(wait.get("line") or "").split())
        note = " ".join(str(wait.get("note") or "").split())
        cited = _URL.search(line)
        source = cited.group(0).rstrip(_URL_TRAILING) if cited else ""
        if not source:
            base = str(getattr(self.mesh, "base", "") or "")
            if not base.startswith("https://"):
                return None
            source = f"{base}/tasks/{a.task_id}"
        why = line
        if len(why) < MIN_WHY and note:
            why = f"{why} {note}".strip()
        if len(why) < MIN_WHY:
            why = f"{why} (the runner holds the card until {when})".strip()
        ref = f"{a.task8}-{(parse_time(when) or now()).strftime('%Y%m%dT%H%MZ')}"
        return {"event_ref": _event_ref("time", ref), "source": source[:EVIDENCE_MAX], "why": why[:EVIDENCE_MAX]}

    # ------------------------------------------------------------- unschedule
    def _end_schedule(self, a: Attempt, wait: dict) -> None:
        """Take back the start_after this wait set. Never forgets one it could not clear:
        a failure is kept in the store and retried by ``retry_unschedules``."""
        mine = wait_schedules(wait)
        outcome, held = self._unschedule(a.task_id, mine)
        if outcome in ("cleared", "gone"):
            self._forget_unschedule(a.task_id)
        elif self.store is not None:
            self._remember_unschedule(a.task_id, [p for p in mine if p[0] == held] if held else mine)
            log.warning("%s: unschedule #%s: %s; retried on later ticks", self.lane, a.task8, outcome)
        else:
            log.warning("%s: unschedule #%s: %s", self.lane, a.task8, outcome)
            return                             # no store: the wait keeps it, the next wake retries
        wait.pop("scheduled", None)
        wait.pop("scheduled_receipt", None)
        wait.pop("scheduled_maybe", None)

    def _unschedule(self, task_id: str, mine: list) -> tuple[str, str]:
        """Clear the task's start_after if it is one of ``mine`` (instants, or (instant, receipt) as
        ``same_schedule`` matches them). Returns (outcome, instant):
        ``cleared``; ``gone`` (no schedule, someone else's, a person's, or the task is gone: left
        alone); anything else is the error that kept it. Mesh clears an agent's start_after only
        through compare-clear, which removes exactly the schedule that was read: on a 409 the task
        is read again and the clear tried once more."""
        mine = [(m, "") if isinstance(m, str) else (str(m[0]), str(m[1] or "")) for m in mine]
        last = ""
        for attempt in range(UNSCHEDULE_TRIES):
            try:
                task = self.mesh.task(task_id)
            except MeshError as e:
                if e.status in (404, 410):
                    return "gone", ""
                return str(e), ""
            task = task.get("task", task) if isinstance(task, dict) else {}
            held = next((v for v, r in mine if same_schedule(task, v, r)), "")
            if not held:
                return "gone", ""              # nothing to clear, or a schedule someone else set
            try:
                self._clear_start_after(task_id, task)
                if attempt:
                    log.info("%s: unschedule #%s: cleared after %d conflict(s)", self.lane, task_id[:8], attempt)
                return "cleared", held
            except MeshError as e:
                last = str(e)
                if e.status == 403 and "person" in str(e.body or e).casefold():
                    log.info("%s: unschedule #%s: start_after was set by a person; left alone",
                             self.lane, task_id[:8])
                    return "gone", held
                if e.status != 409:
                    return last, held
        return last, held

    def _clear_start_after(self, task_id: str, task: dict) -> None:
        """One clear of the schedule ``task`` shows: compare-clear with the date, version, origin and
        receipt as read, so a schedule set again meanwhile (even to the same instant) is not removed.
        A Mesh that shows no ``start_after_origin`` predates provenance and has no such endpoint: the
        plain null write is all it knows."""
        origin, version = task.get("start_after_origin"), task.get("version")
        if origin is None or version is None:
            self.mesh.patch_task(task_id, {"start_after": None})
            return
        receipt = task.get("start_after_receipt_id")
        self.mesh.compare_clear_start_after(
            task_id, expected_start_after=task["start_after"], expected_version=version,
            expected_origin=origin, schedule_receipt_id=receipt,
            # the same read repeats the same key (a lost answer is replayed, not cleared twice);
            # a changed schedule or version is a different clear
            idempotency_key=f"mesh-runner:{self.lane}:{receipt or origin}:{version}"[:200],
            reason="the runner's wait ended; it takes back the start_after it set")

    def clear_start_after(self, task_id: str, current: str, receipt: str = "") -> str:
        """Take back ``current`` (a start_after read from the task) outside a wait's own end, for a
        task that goes back to the queue. Never raises: what could not be cleared is kept for the
        per-tick retry and the caller carries on. ``receipt``: the one the runner's write got, so a
        date set again for the same moment by someone else is left alone. Returns the outcome of
        ``_unschedule``."""
        outcome, held = self._unschedule(task_id, [(current, receipt)])
        if outcome not in ("cleared", "gone"):
            if self.store is not None:
                self._remember_unschedule(task_id, [(held or current, receipt)])
            log.warning("%s: unschedule #%s: %s%s", self.lane, task_id[:8], outcome,
                        "; retried on later ticks" if self.store is not None else "")
        return outcome

    def runner_schedules(self, task_id: str) -> list[tuple[str, str]]:
        """Every start_after a wait of this runner wrote on the task, as (instant, receipt): what any
        attempt's wait holds (``wait_schedules``, as ``reconcile_orphan_schedule`` reads them) and
        what this lane still has to take back (``UNSCHEDULE_MARK``: a wait's clear that failed is kept
        there after the wait has forgotten it). Any other date on the card is someone else's: an
        agent's, a person's, or a schedule set through the API; the runner never clears or overrides it."""
        if self.store is None or not task_id:
            return []
        found = [p for a in self.store.on_task(task_id) for p in wait_schedules(a.wait)]
        raw = self._marks().get_raw(UNSCHEDULE_KEY, task_id)
        return found + (_marked_schedules(raw[0]) if raw else [])

    def runner_schedule_of(self, task_id: str, task: dict | None) -> tuple[str, str] | None:
        """The runner schedule (instant, receipt) the card's start_after is (``same_schedule``), or None:
        a date no wait of this runner wrote."""
        if not task or not task.get("start_after"):
            return None
        return next((p for p in self.runner_schedules(task_id) if same_schedule(task, *p)), None)

    def _remember_unschedule(self, task_id: str, scheduled: list) -> None:
        pairs = [(s, "") if isinstance(s, str) else (str(s[0]), str(s[1] or "")) for s in scheduled]
        self._marks().set(
            UNSCHEDULE_KEY,
            {"scheduled": [v for v, _ in pairs], "receipts": {v: r for v, r in pairs if r}, "since": iso()},
            task_id,
        )
        self._unschedule_due[task_id] = (now() + UNSCHEDULE_RETRY, UNSCHEDULE_RETRY)

    def _forget_unschedule(self, task_id: str) -> None:
        self._unschedule_due.pop(task_id, None)
        if self.store is not None:
            mark_store = self._marks()
            if mark_store.is_set(UNSCHEDULE_KEY, task_id):
                mark_store.clear(UNSCHEDULE_KEY, task_id)

    def retry_unschedules(self) -> None:
        """Pending clears of schedules this lane set: retried with a growing pause until one
        lands or the task no longer carries that instant. Logged once per outcome."""
        if not self.enabled or self.store is None:
            return
        budget = UNSCHEDULE_PER_PASS
        mark_store = self._marks()
        for task_id in sorted(mark_store.marked_tasks(UNSCHEDULE_KEY)):
            if budget <= 0:
                break
            due = self._unschedule_due.get(task_id)
            if due and now() < due[0]:
                continue
            raw = mark_store.get_raw(UNSCHEDULE_KEY, task_id)
            # a schedule that has passed holds nothing any more: stop retrying it
            scheduled = [p for p in _marked_schedules(raw[0] if raw else "") if (parse_time(p[0]) or now()) > now()]
            if not scheduled:
                self._forget_unschedule(task_id)
                continue
            budget -= 1
            outcome, _ = self._unschedule(task_id, scheduled)
            if outcome == "cleared":
                log.info("%s: unschedule #%s: cleared on retry", self.lane, task_id[:8])
            elif outcome == "gone":
                log.info("%s: unschedule #%s: start_after changed meanwhile; left alone",
                         self.lane, task_id[:8])
            else:
                step = min((due[1] if due else UNSCHEDULE_RETRY) * 2, UNSCHEDULE_RETRY_MAX)
                self._unschedule_due[task_id] = (now() + step, step)
                continue                       # already logged when it was first kept
            self._forget_unschedule(task_id)

    def reconcile_orphan_schedule(self, task: dict) -> bool:
        """A task held by a start_after that a closed attempt (any lane of this runner) set
        and no open attempt owns: that schedule outlived its wait. Clear it; True when the
        task is no longer held by it. At most once per ``ORPHAN_CHECK`` per task."""
        if not self.enabled or self.store is None:
            return False
        current = task.get("start_after")
        until = parse_time(current)
        task_id = task.get("id") or ""
        if not task_id or until is None or until <= now():
            return False
        checked = self._orphan_checked.get(task_id)
        if checked and now() - checked < ORPHAN_CHECK:
            return False
        self._orphan_checked[task_id] = now()
        # every attempt on the task, however old: a time wait may schedule days ahead, so an
        # attempt closed long ago can still hold the task (the task_id index keeps this cheap)
        attempts = self.store.on_task(task_id)

        if any(a.state in OPEN for a in attempts):
            return False                       # an open attempt owns the task's waits
        mine = [p for a in attempts for p in wait_schedules(a.wait) if same_schedule(task, *p)]
        if not mine:
            return False
        outcome, _ = self._unschedule(task_id, mine)
        if outcome == "cleared":
            log.info("%s: #%s start_after %s left by an ended wait; cleared",
                     self.lane, task_id[:8], current)
            return True
        if outcome != "gone":
            log.warning("%s: orphan unschedule #%s: %s", self.lane, task_id[:8], outcome)
        return False

    def _edge_denied(self, task_id: str, what: str) -> bool:
        denied_key = EDGE_DENIED_PREFIX.subkey(f":{what}")
        if (task_id, denied_key.name) in self._edges_denied:
            return True
        if self.store is None:
            return False
        if self._marks().is_set(denied_key, task_id):
            self._edges_denied.add((task_id, denied_key.name))
            return True
        return False

    def _deny_edge(self, task_id: str, what: str) -> None:
        """Remember that Mesh answered 403 for this edge operation: the same key is refused the
        same way on every later tick, so asking again only fills the log."""
        denied_key = EDGE_DENIED_PREFIX.subkey(f":{what}")
        self._edges_denied.add((task_id, denied_key.name))
        if self.store is not None:
            self._marks().set(denied_key, "403", task_id)

    def _edge_still_ours(self, a: Attempt, wait: dict) -> bool:
        """True while the edge this WAIT created still has the shape it was created with
        (blocks / task_done). A gone edge needs no delete; one an operator narrowed
        (task_done -> deployed...) or retyped is theirs now: cleanup neither deletes nor downgrades it.
        An unreadable edge set raises MeshError: the edge stays recorded and cleanup is retried."""
        outgoing = card_wait_reconcile.readable_outgoing(self.mesh.dependencies(a.task_id), a.task_id)
        if outgoing is None:
            raise MeshError(502, "edge set unreadable")
        for e in outgoing:
            if e.get("id") == wait["edge"]:
                if (e.get("dependency_type") == "blocks"
                        and e.get("condition") == (wait.get("edge_condition") or "task_done")):
                    return True
                log.info("%s: edge #%s %s is %s/%s now (changed by its owner); left in place",
                         self.lane, a.task8, wait["edge"], e.get("dependency_type"), e.get("condition"))
                return False
        return False

    # The keys a typed card wait keeps for the edge Mesh made for it: removed together when it ends.
    _WAIT_EDGE_KEYS = ("edge", "edge_generation", "edge_owner_wait", "edge_condition")

    @staticmethod
    def _bind_wait_edge(wait: dict) -> bool:
        """A typed card wait takes the edge Mesh declared for it as its own (``edge`` with the generation
        and the owning wait id) when the receipt says this wait owns it. Without that proof (no receipt
        fields, owned=false: a person's, a lead's or another agent's edge) nothing is bound and the
        edge stays the old read-only ``observe_edge``, never deleted. True when bound."""
        dep, owner = wait.get("card_dependency"), wait.get("mesh_wait_id")
        if (wait.get("kind") != "card" or not isinstance(dep, dict) or dep.get("owned") is not True
                or not isinstance(owner, str) or not owner
                or not isinstance(dep.get("id"), str) or not dep["id"]
                or type(dep.get("generation")) is not int or dep["generation"] < 1):
            return False
        wait.update(edge=dep["id"], edge_generation=dep["generation"], edge_owner_wait=owner)
        wait.pop("observe_edge", None)
        if wait.get("card_condition"):
            wait["edge_condition"] = wait["card_condition"]
        return True

    def end_unarmed_card_wait(self, a: Attempt, wait: dict, why: str) -> None:
        """A typed card wait the runner sent back at its declaration is never armed, so no wake ends it.
        Remove the edge Mesh declared for it, only when the receipt says this wait owns it (the same
        owner-checked delete a wake uses); any other edge stays. A failed delete is logged and left."""
        if self.enabled and self._bind_wait_edge(wait):
            self.on_end(a, wait, why, close_request=False)

    @staticmethod
    def _legacy_typed_card_wait(wait: dict) -> bool:
        """A typed card wait declared before this runner carried the receipt's edge fields: it only
        observes the edge Mesh made for it (or, server-observed, never looked at it)."""
        return bool(wait.get("kind") == "card" and wait.get("mesh_wait_id") and "card_dependency" not in wait
                    and (wait.get("observe_edge") or wait.get("server_observed") is True))

    def _adopt_wait_edge(self, a: Attempt, wait: dict) -> None:
        """Read a legacy typed card wait's receipt once, when it ends, and bind its edge if Mesh says this
        wait owns it (the same proof a new wait carries from its turn). A failed read binds nothing."""
        try:
            receipt = self.mesh.wait_receipt(a.task_id, wait["mesh_wait_id"])
        except (MeshError, OSError) as e:
            log.warning("%s: wait edge #%s: receipt %s unreadable (%s); edge left in place",
                        self.lane, a.task8, str(wait["mesh_wait_id"])[:8], e)
            return
        receipt = receipt if isinstance(receipt, dict) else {}
        dep = outcome.card_dependency(receipt) if receipt.get("id") == wait["mesh_wait_id"] else None
        wait["card_dependency"] = dep or {"id": "", "generation": None, "owned": False}
        if wait.get("observe_edge") and wait["card_dependency"]["id"] != wait["observe_edge"]:
            return                                   # the receipt names another edge: not this one
        self._bind_wait_edge(wait)

    def _end_wait_edge(self, a: Attempt, wait: dict) -> None:
        """Remove the edge Mesh made for this typed card wait with the owner-checked delete (the
        generation and owner wait it was declared with). 409: an operator or a newer wait of this agent
        took or changed the edge; 404/410: gone; 403: not this lane's to remove. Each leaves the edge
        as it is and is not asked again. Only a transient failure keeps it for the next cleanup."""
        edge = str(wait["edge"])
        if not self._edge_denied(a.task_id, "del:" + edge):
            try:
                self.mesh.delete_wait_dependency(a.task_id, edge, wait.get("edge_generation"),
                                                 str(wait["edge_owner_wait"]))
                log.info("%s: #%s removed the edge %s of its wait %s", self.lane, a.task8, edge,
                         str(wait["edge_owner_wait"])[:8])
            except ValueError as e:                  # no compare-delete possible: never a blind delete
                log.warning("%s: wait edge #%s %s: %s; left in place", self.lane, a.task8, edge, e)
            except (MeshError, OSError) as e:
                status = e.status if isinstance(e, MeshError) else 0
                if status == 0 or status == 429 or status >= 500:
                    log.warning("%s: wait edge #%s %s: %s; kept for the next cleanup", self.lane, a.task8, edge, e)
                    return
                if status == 403:
                    self._deny_edge(a.task_id, "del:" + edge)
                if status == 409:
                    log.info("%s: wait edge #%s %s changed owner or generation since the wait declared it; "
                             "left in place", self.lane, a.task8, edge)
                elif status not in (404, 410):
                    log.warning("%s: wait edge #%s %s: %s; left in place, not retried", self.lane, a.task8, edge, e)
        for key in self._WAIT_EDGE_KEYS:
            wait.pop(key, None)

    def _add_edge(self, a: Attempt, wait: dict) -> None:
        if self._edge_denied(a.task_id, "add:" + str(wait.get("target"))):
            return
        try:
            target = self.mesh.task_by_short(wait["target"])
            target_id = target.get("id")
            if not target_id or target_id == a.task_id:
                return
            # Never recreate or take over what an operator shaped: an existing edge to this
            # target (any type/condition, e.g. narrowed task_done -> deployed) stays as it is and
            # is not ours to clean up; a link a user deleted for this target is not restored by
            # a re-declared WAIT. An unreadable edge set creates nothing (fail closed).
            outgoing = card_wait_reconcile.readable_outgoing(self.mesh.dependencies(a.task_id), a.task_id)
            if outgoing is None:
                return
            existing = [e for e in outgoing if e["depends_on_task_id"] == target_id]
            if existing:
                # Read-only binding: the wait may watch that one blocking edge's typed verdict
                # (observe_edge) but it owns nothing, so cleanup never deletes or downgrades it.
                blocking = [e for e in existing if e["dependency_type"] == "blocks"]
                if len(blocking) == 1 and len(existing) == 1:
                    wait["observe_edge"] = blocking[0]["id"]
                return
            if self.store is not None and self._marks().is_set(
                runner_env.EDGE_REMOVED_PREFIX.subkey(f":{wait.get('target')}"), a.task_id
            ):
                log.info("%s: edge #%s → #%s was removed by a user; not restored", self.lane, a.task8, wait.get("target"))
                return
            # a card wait with a typed target_condition names what it waits for; the plain form stays task_done
            condition = str(wait.get("card_condition") or "")
            edge = (self.mesh.add_dependency(a.task_id, target_id, condition) if condition
                    else self.mesh.add_dependency(a.task_id, target_id))
            edge_id = edge.get("id") or (edge.get("dependency") or {}).get("id")
            if edge_id:
                wait["edge"] = edge_id
                if condition:
                    wait["edge_condition"] = condition
        except MeshError as e:
            if e.status == 403:            # a card of a workspace this key cannot see: asked once
                self._deny_edge(a.task_id, "add:" + str(wait.get("target")))
                log.warning("%s: edge #%s → #%s: %s; not retried", self.lane, a.task8, wait.get("target"), e)
            elif e.status != 409:          # an edge that already exists is fine
                log.warning("%s: edge #%s → #%s: %s", self.lane, a.task8, wait.get("target"), e)

    def _resolve_agent(self, handle: str, me: dict) -> dict | None:
        key = (handle or "").casefold()
        stale = self._agents_at is None or now() - self._agents_at > dt.timedelta(minutes=10)
        if key and key not in self._agents and stale:
            # a MeshError propagates: the caller retries instead of treating the
            # addressee as a human
            fresh = {str(ag.get("name", "")).casefold(): ag
                     for ag in self.mesh.workspace_agents(me.get("workspace_id", ""))}
            self._agents, self._agents_at = fresh, now()
        return self._agents.get(key)

    def agent_names(self, me: dict) -> list[str]:
        """Names of the workspace agents (cached for 10 minutes like ``_resolve_agent``).
        A lookup failure returns what is cached: the caller only uses it for a hint."""
        stale = self._agents_at is None or now() - self._agents_at > dt.timedelta(minutes=10)
        if stale:
            try:
                self._agents = {str(ag.get("name", "")).casefold(): ag
                                for ag in self.mesh.workspace_agents(me.get("workspace_id", ""))}
                self._agents_at = now()
            except Exception:
                pass
        return [str(ag.get("name") or "") for ag in self._agents.values() if ag.get("name")]

    def agent_name_by_id(self, agent_id: str, me: dict) -> str:
        """The name of a workspace agent given its id, '' when unknown (a lookup
        failure is not an error here: the caller falls back to the id)."""
        def find() -> str:
            return next((str(ag.get("name") or "") for ag in self._agents.values()
                         if ag.get("id") == agent_id), "")
        if find():
            return find()
        try:
            self._agents = {str(ag.get("name", "")).casefold(): ag
                            for ag in self.mesh.workspace_agents(me.get("workspace_id", ""))}
            self._agents_at = now()
        except Exception:
            return ""
        return find()

    def pending_cleanup(self, wait: dict) -> bool:
        return bool(wait.get("scheduled") or wait.get("scheduled_maybe") or wait.get("edge")
                    or wait.get("request"))

    @staticmethod
    def _decision_key(task_id: str, recipient: str, wait: dict) -> str:
        question = " ".join((wait.get("note") or "").split())
        identity = [task_id, recipient, question]
        if wait.get("access_request"):
            identity.append(ACCESS_REQUEST_LABEL)  # a metadata-only request cannot carry executable work
        return hashlib.sha256(json.dumps(identity, ensure_ascii=False).encode()).hexdigest()

    def _access_request(self, wait: dict, addressee: dict) -> bool:
        """Only explicit operations to a configured metadata-only recipient need this route."""
        return (addressee.get("id") in self._decision_metadata_recipients
                and is_ops_request(wait.get("question") or wait.get("note") or ""))

    def _retain_legacy_decision(self, a: Attempt, wait: dict) -> None:
        if not wait.get("request") or self._decision(a.task_id) or self.store is None:
            return
        try:
            recipient = wait.get("recipient_id")
            if not recipient:
                recipient = (self._resolve_agent(wait.get("handle") or "", self.mesh.me()) or {}).get("id")
            if not recipient:
                return                     # uncertainty: leave the existing wait receipt intact
            record = {"key": self._decision_key(a.task_id, recipient, wait), "recipient": recipient,
                      "lane": self.lane, "state": "open", "request": dict(wait["request"])}
            self._save_decision(a.task_id, record)
        except MeshError as e:
            log.warning("%s: retain decision #%s: HTTP %s", self.lane, a.task8, e.status)

    def _decision(self, task_id: str) -> dict:
        return self._marks().get(DECISION_KEY, task_id) if self.store else {}

    def _save_decision(self, task_id: str, record: dict) -> None:
        if self.store is not None:
            active = bool(record and record.get("state") != "closed")
            mark_store = self._marks()
            if active:
                mark_store.set(DECISION_KEY, record, task_id)
            else:
                mark_store.clear(DECISION_KEY, task_id)
                self._decision_checked.pop(task_id, None)
            self._remember_request(task_id, record)

    # ------------------------------------------------------------- request reuse
    @staticmethod
    def _question_text(wait: dict) -> str:
        """A question as compared for a verbatim repeat: whitespace collapsed, case-folded."""
        return " ".join((wait.get("note") or "").split()).casefold()

    def _same_question(self, task_id: str, asked: str | None, note: str) -> bool:
        """``note`` asks what ``asked`` (a remembered question) asked: verbatim up to whitespace and
        case, or, with ``identical_no_reopen``, up to ``normalized_question``."""
        if asked is None:
            return False
        if self.identical_no_reopen:
            return normalized_question(asked, task_id) == normalized_question(note, task_id)
        return asked == self._question_text({"note": note})

    def _asked_on(self, task_id: str, entry: dict | None, note: str) -> bool:
        """``note`` repeats a question already put on the request ``entry`` stands for: its current
        question or any question answered on it before (``answered``), not only the last one."""
        entry = entry or {}
        return any(self._same_question(task_id, q, note)
                   for q in (entry.get("question"), *(entry.get("answered") or ())) if q is not None)

    @staticmethod
    def _answered_history(reuse: dict, closed_done: bool) -> list[str]:
        """The questions answered on a request: those it carried before, plus its current one when
        the request was closed as done (an answer, not a cancellation). Newest last. Never truncated:
        an evicted question could reopen its request again; the reuse window bounds the history,
        since the whole entry expires with ``decision_reuse_hours``."""
        history = [q for q in (reuse.get("answered") or ()) if q]
        current = reuse.get("question")
        if closed_done and current and current not in history:
            history.append(current)
        return history

    def _identical(self, task_id: str, entry: dict | None, wait: dict) -> bool:
        """``wait`` repeats a question of the request ``entry`` stands for, from the same asker:
        attached to that request as it is (``identical_no_reopen``)."""
        entry = entry or {}
        return (self.identical_no_reopen and entry.get("lane") in (None, "", self.lane)
                and self._asked_on(task_id, entry, wait.get("note") or ""))

    def _recent(self, task_id: str) -> dict:
        """Requests filed for this source, by recipient id (kept after they close)."""
        return self._marks().get(DECISION_RECENT_KEY, task_id) if self.store else {}

    @staticmethod
    def _filed_at(record: dict, remembered: dict | None, default: str | None = None) -> str:
        """When a record's request was filed: its own stamp, its create's start, what was
        remembered for the same card, else ``default`` (now)."""
        return (record.get("filed_at") or record.get("started_at") or (remembered or {}).get("filed_at")
                or (iso() if default is None else default))

    def _fresh(self, entry: dict | None) -> bool:
        """The request was filed within the reuse window."""
        filed = parse_time((entry or {}).get("filed_at"))
        return bool(self.reuse_window and filed and now() - filed < self.reuse_window)

    def _remember_request(self, task_id: str, record: dict) -> None:
        """Keep the request a record is bound to, so a later question from the same source to
        the same recipient finds it after it closed (and after a restart)."""
        if self.reuse_window is None or self.store is None:
            return
        req, recipient = (record or {}).get("request"), (record or {}).get("recipient")
        if not isinstance(req, dict) or not req.get("id") or not recipient:
            return
        recent = self._recent(task_id)
        prev = recent.get(recipient) or {}
        same_card = (prev.get("request") or {}).get("id") == req["id"]
        entry = {"request": {"id": req["id"], "project_id": req.get("project_id")},
                 "filed_at": self._filed_at(record, prev if same_card else None),
                 "question": record.get("question"), "asked_at": record.get("asked_at"),
                 "lane": record.get("lane")}
        if record.get("answered"):
            entry["answered"] = list(record["answered"])
        # expired entries go, the current recipient's included: an expired request is never reused
        kept = {r: e for r, e in {**recent, recipient: entry}.items() if self._fresh(e)}
        if kept != recent:
            mark_store = self._marks()
            if kept:
                mark_store.set(DECISION_RECENT_KEY, kept, task_id)
            else:
                mark_store.clear(DECISION_RECENT_KEY, task_id)

    def _forget_request(self, task_id: str, recipient: str) -> bool:
        """Drop a remembered request that cannot be reused (gone or reassigned). False, so the
        caller files a new one."""
        recent = self._recent(task_id)
        if recent.pop(recipient, None) is not None:
            mark_store = self._marks()
            if recent:
                mark_store.set(DECISION_RECENT_KEY, recent, task_id)
            else:
                mark_store.clear(DECISION_RECENT_KEY, task_id)
        return False

    def _reusable(self, task_id: str, recipient: str, active: dict) -> dict | None:
        """The request this source last filed for ``recipient`` within the reuse window:
        the open record's when it is for this recipient, else the remembered one."""
        if self.reuse_window is None or self.store is None:
            return None
        if (active and active.get("state") == "open" and active.get("recipient") == recipient
                and (active.get("request") or {}).get("id")):
            remembered = self._recent(task_id).get(recipient) or {}
            same_card = (remembered.get("request") or {}).get("id") == active["request"]["id"]
            entry = dict(active, filed_at=self._filed_at(active, remembered if same_card else None, ""))
            return entry if self._fresh(entry) else None
        entry = self._recent(task_id).get(recipient)
        return dict(entry) if entry and (entry.get("request") or {}).get("id") and self._fresh(entry) else None

    def _end_decision(self, task_id: str, record: dict, why: str) -> bool:
        if record.get("state") == "closed":
            return True
        if not record.get("request"):
            # A create may have succeeded before its response/local receipt. Never
            # create another question until reconcile_decisions adopts or repeats it.
            return False
        record.update(state="closing", close_reason=why)
        self._save_decision(task_id, record)
        pending = {"request": dict(record["request"])}
        self._close_decision(pending, why, task_id=task_id, record=record)
        if pending.get("request"):
            return False
        record["state"] = "closed"
        self._save_decision(task_id, record)
        return True

    def reconcile_decisions(self) -> None:
        """Bounded retries survive a failed close and an attempt disappearing.

        Each owner checks at most ten retained questions per pass, no more often
        than the runtime-state heartbeat. Reassignment alone never closes one.
        """
        if not self.enabled or self.store is None:
            return
        records = self._marks().marked(DECISION_KEY)
        keys = sorted(task_id for task_id, record in records.items()
                      if record.get("lane") == self.lane and record.get("state") in ("open", "closing", "creating"))
        start = next((i for i, key in enumerate(keys) if key > self._decision_cursor), 0)
        budget = 10
        for task_id in keys[start:] + keys[:start]:
            if budget <= 0:
                break
            self._decision_cursor = task_id
            previous = self._decision_checked.get(task_id)
            if previous and now() - previous < HEARTBEAT:
                continue
            self._decision_checked[task_id] = now()
            budget -= 1
            record = records[task_id]
            if record.get("state") == "creating":
                self._reconcile_creating(task_id, record)
                continue
            if record.get("state") == "closing":
                self._end_decision(task_id, record, record.get("close_reason") or "answered")
                continue
            try:
                task = self.mesh.task(task_id)
                task = task.get("task", task)
                if self.cats.category(task) in ("done", "cancelled"):
                    self._end_decision(task_id, record, queue_cleanup.TERMINAL_REASON)
            except MeshError as e:
                log.warning("%s: decision terminal check #%s: HTTP %s", self.lane, task_id[:8], e.status)

    def _reconcile_creating(self, task_id: str, record: dict) -> None:
        """Settle a create whose outcome the runner never saw (timeout, 5xx, crash).

        A card carrying this create's marker is adopted. Only after the create window
        and two searches that both found nothing is the create repeated, once, and only
        while the lane still waits on the very question the record was made for.
        """
        try:
            source = self.mesh.task(task_id)
            source = source.get("task", source)
            project_id = record.get("project_id") or source.get("project_id")
            terminal = self.cats.category(source) in ("done", "cancelled")
            found = self._find_decision_card(project_id, record) if project_id else None
        except MeshError as e:
            log.warning("%s: decision reconcile #%s: HTTP %s", self.lane, task_id[:8], e.status)
            return
        if found:
            why = queue_cleanup.TERMINAL_REASON if terminal else ""
            if not terminal:
                try:
                    if self._question_still_awaited(task_id, record) is None:
                        why = "lane no longer waits on this question"
                except MeshError as e:
                    log.warning("%s: decision reconcile #%s: HTTP %s", self.lane, task_id[:8], e.status)
                    return
            record.update(state="open", request={"id": found["id"], "project_id": project_id},
                          asked_at=_asked_at(found, record.get("asked_at") or record.get("started_at") or iso()))
            for stale in ("absent", "reported"):
                record.pop(stale, None)
            self._save_decision(task_id, record)
            if why:
                # A card nobody waits for is closed, never bound to the lane.
                log.info("%s: decision create #%s found card #%s but %s: closing it, key=%s",
                         self.lane, task_id[:8], found["id"][:8], why, record["key"])
                self._end_decision(task_id, record, why)
            else:
                log.info("%s: decision create #%s adopted card #%s, key=%s", self.lane, task_id[:8],
                         found["id"][:8], record["key"])
            return
        if terminal:
            self._save_decision(task_id, {})
            log.info("%s: decision create #%s dropped: source task is terminal, no card, key=%s",
                     self.lane, task_id[:8], record["key"])
            return
        record["absent"] = int(record.get("absent") or 0) + 1
        started = parse_time(record.get("started_at"))     # legacy records carry none: long past
        if record["absent"] < 2 or (started and now() - started < CREATE_WINDOW):
            self._save_decision(task_id, record)
            return
        if record.get("retried"):
            try:
                if self._question_still_awaited(task_id, record) is None:
                    self._save_decision(task_id, {})    # nobody waits for it any more
                    log.info("%s: decision create #%s dropped: retry spent and the lane moved on, key=%s",
                             self.lane, task_id[:8], record["key"])
                    return
            except MeshError as e:
                log.warning("%s: decision reconcile #%s: HTTP %s", self.lane, task_id[:8], e.status)
                return
            if not record.get("exhausted"):
                record["exhausted"] = True
                log.error("%s: decision create #%s: no card after the retry; operator reconciliation "
                          "required, key=%s", self.lane, task_id[:8], record["key"])
            self._save_decision(task_id, record)
            return
        self._retry_create(task_id, record, source, project_id)

    def _question_still_awaited(self, task_id: str, record: dict) -> tuple[Attempt, dict] | None:
        """The waiting attempt and recipient when this lane still waits on the very
        question (same key, same recipient) the record was made for, else None.
        A MeshError propagates: uncertainty is neither yes nor no."""
        waiting = next((x for x in self.store.waiting_on_task(task_id)
                        if x.task_id == task_id and x.agent == self.lane
                        and x.wait.get("kind") == "decision" and x.wait.get("handle")), None)
        if not waiting:
            return None
        addressee = self._resolve_agent(waiting.wait["handle"], self.mesh.me())
        if (not addressee or addressee.get("id") != record.get("recipient")
                or self._decision_key(task_id, addressee["id"], waiting.wait) != record["key"]):
            return None
        return waiting, addressee

    def _find_decision_card(self, project_id: str, record: dict) -> dict | None:
        """The card this create produced, oldest first. A record made before create
        markers existed matches by key, and only while the card is still open: the key
        repeats for every cycle of the same question, so a closed match is an old one."""
        create_id = record.get("create_id")
        token = f"decision-create:{create_id}" if create_id else f"decision-key:{record['key']}"
        marker = f"[runner {token}]"
        hits = []
        for item in self.mesh.find_tasks(project_id, token):
            card = self.mesh.task(item["id"])
            card = card.get("task", card)
            if marker not in (card.get("description") or ""):
                continue
            if not create_id and self.cats.category(card) in ("done", "cancelled"):
                continue
            hits.append(card)
        hits.sort(key=lambda c: c.get("created_at") or "")
        return hits[0] if hits else None

    def _retry_create(self, task_id: str, record: dict, source: dict, project_id: str) -> None:
        try:
            awaited = self._question_still_awaited(task_id, record)
        except MeshError as e:
            log.warning("%s: decision reconcile #%s: HTTP %s", self.lane, task_id[:8], e.status)
            return
        if awaited is None:
            self._save_decision(task_id, {})        # the lane no longer waits on this question
            log.info("%s: decision create #%s dropped: no card and the lane waits on another question, "
                     "key=%s", self.lane, task_id[:8], record["key"])
            return
        waiting, addressee = awaited
        create_id = record.get("create_id") or uuid.uuid4().hex
        try:
            # Every preflight read comes first: a transient failure here leaves the
            # record untouched, so the next pass still has its one retry.
            fields = self._decision_fields(waiting, dict(source, project_id=project_id), waiting.wait,
                                           addressee, record["key"], create_id)
        except MeshError as e:
            log.warning("%s: decision create retry #%s: preflight HTTP %s", self.lane, task_id[:8], e.status)
            return
        record["create_id"] = create_id
        record["retried"] = True                    # persisted right before the POST: at most one retry
        self._save_decision(task_id, record)
        asking = iso()
        try:
            created = self.mesh.create_task(project_id, fields)
            if not created.get("id"):
                raise MeshError(0, "missing task identity")
        except MeshError as e:
            # One POST, whatever the answer: `retried` stays set, nothing posts again.
            if e.status in (400, 401, 403, 404, 422):
                record["exhausted"] = True
                self._save_decision(task_id, record)
                log.error("%s: decision re-create rejected HTTP %s; operator reconciliation required, "
                          "key=%s", self.lane, e.status, record["key"])
            else:
                log.warning("%s: decision create retry #%s: HTTP %s", self.lane, task_id[:8], e.status)
            return
        record.update(state="open", request={"id": created["id"], "project_id": project_id},
                      asked_at=_asked_at(created, asking))
        for stale in ("absent", "reported"):
            record.pop(stale, None)
        self._save_decision(task_id, record)
        log.info("%s: decision create #%s repeated once after no card was found: #%s, key=%s",
                 self.lane, task_id[:8], created["id"][:8], record["key"])

    def close_terminal_decision(self, a: Attempt) -> None:
        """Source-task termination closes even a question retained by an older attempt.

        Infrastructure failures and reassignment do not answer a product question.
        An unavailable source card is uncertainty, never permission to close it.
        """
        if not self.enabled or not self.store:
            return
        active = self._decision(a.task_id)
        if not active or active.get("state") == "closed":
            return
        try:
            task = self.mesh.task(a.task_id)
            task = task.get("task", task)
            if self.cats.category(task) in ("done", "cancelled"):
                self._end_decision(a.task_id, active, queue_cleanup.TERMINAL_REASON)
        except MeshError as e:
            log.warning("%s: decision terminal check #%s: HTTP %s", self.lane, a.task8, e.status)

    def _file_decision(self, a: Attempt, task: dict, wait: dict, me: dict) -> None:
        try:
            # A retained question belongs to its source, not an old attempt's
            # cached ownership. Re-check permission before reuse or supersession.
            current = self.mesh.task(a.task_id)
            current = current.get("task", current)
            assignee = current.get("assignee_id") or (current.get("assignee") or {}).get("id")
            if (assignee != me.get("id")
                    or self.cats.category(current) in ("done", "cancelled")):
                return
            task = current
            addressee = self._resolve_agent(wait["handle"], me)
        except MeshError as e:
            wait["fx"] = False
            log.warning("%s: decision request #%s: lookup HTTP %s", self.lane, a.task8, e.status)
            return
        if not addressee or addressee.get("id") in (me.get("id"), None):
            return                          # a person or ourselves: the comment is the ask
        if self._deliver_to_addressee_card(a, wait, me, addressee):
            return
        wait["recipient_id"] = addressee["id"]
        wait["access_request"] = self._access_request(wait, addressee)
        key = self._decision_key(a.task_id, addressee["id"], wait)
        active = self._decision(a.task_id)
        if (not wait["access_request"] and not active and not wait.get("request")
                and self._mirror(a, addressee, wait, me)):
            return
        if not active and wait.get("request"):
            # Upgrade an existing parked wait without filing a second request.
            active = {"key": "" if wait["access_request"] else key,
                      "recipient": addressee["id"], "lane": self.lane, "state": "open",
                      "request": wait["request"]}
            self._save_decision(a.task_id, active)
        if active and active.get("state") != "closed":
            if (active.get("key") == key and active.get("attached_closed") and wait.get("rechecks")
                    and active.get("request")):
                # attached to a closed request, handed back by the re-check and asked again: a request
                # closed as done answered it and stays closed (``_reuse_decision`` attaches again); one
                # closed without an answer (cancelled) is reopened and the addressee asked once more
                reuse = self._reusable(a.task_id, addressee["id"], active) or dict(active)
                if self._reuse_decision(a, task, wait, addressee, key, reuse, ask=True):
                    return
            elif active.get("key") == key:
                active["lane"] = self.lane
                self._save_decision(a.task_id, active)
                if active.get("request"):
                    wait["request"] = dict(active["request"])
                else:
                    wait["fx"] = False      # keep adopting an ambiguous create until its card is known
                if active.get("attached_closed"):
                    wait["attached_closed"] = active["attached_closed"]
                return                      # pending create is fail-closed too
            if active.get("recipient") == addressee["id"]:
                # a changed question to the same recipient is asked on the request it already has
                reuse = self._reusable(a.task_id, addressee["id"], active)
                if reuse is None and active.get("request") and self._identical(a.task_id, active, wait):
                    reuse = dict(active)    # the same question is attached to its open request, however old
                if reuse and self._reuse_decision(a, task, wait, addressee, key, reuse):
                    return
            if not self._end_decision(a.task_id, active, "superseded by a changed question or recipient"):
                wait["fx"] = False
                return
        reuse = self._reusable(a.task_id, addressee["id"], {})
        if reuse and self._reuse_decision(a, task, wait, addressee, key, reuse):
            return
        if self.store is None:
            # Durable identity is required for creation; no restart-unsafe fallback.
            wait["fx"] = False
            return
        posting = False
        try:
            create_id = uuid.uuid4().hex
            fields = self._decision_fields(a, task, wait, addressee, key, create_id)
            asking = iso()
            active = {"key": key, "recipient": addressee["id"], "lane": self.lane, "state": "creating",
                      "create_id": create_id, "project_id": task["project_id"], "started_at": iso(),
                      "filed_at": asking, "question": self._question_text(wait), "asked_at": asking}
            self._save_decision(a.task_id, active)  # before POST: crash cannot trigger another create
            posting = True
            created = self.mesh.create_task(task["project_id"], fields)
            if not created.get("id"):
                raise MeshError(0, "missing task identity")
            active.update(state="open", request={"id": created["id"], "project_id": task["project_id"]},
                          asked_at=_asked_at(created, asking))
            self._save_decision(a.task_id, active)
            wait["request"] = dict(active["request"])
            log.info("%s: #%s decision request → %s: #%s", self.lane, a.task8, addressee.get("name"),
                     created["id"][:8])
        except MeshError as e:
            # Rejection before creation is retryable. A timeout/server failure
            # may have committed: retain 'creating'; reconcile_decisions adopts
            # the card carrying create_id, or retries once after the create window.
            if not posting or e.status in (400, 401, 403, 404, 422):
                if active.get("state") == "creating":
                    self._save_decision(a.task_id, {})
                wait["fx"] = False
            else:
                log.error("%s: decision create #%s ambiguous; reconciling by create_id=%s key=%s",
                          self.lane, a.task8, active.get("create_id"), key)
                active["reported"] = True
                self._save_decision(a.task_id, active)
                wait["fx"] = False          # reconcile adopts the card; on_wait then binds it to this wait
            log.warning("%s: decision request #%s: HTTP %s", self.lane, a.task8, e.status)

    @staticmethod
    def _answer_in(comments: list[dict], question: str, recipient: dict, source: str) -> dict | None:
        """A reply to this exact question, never a similarly worded progress note.

        A server answer names its ask; a plain ``Answer:`` must follow the latest ask to this recipient.
        The typed ask header supplies the recipient, while its metadata supplies the stable request id.
        """
        matching: dict[str, str] = {}
        latest = ""
        latest_matches = False
        result = None
        for c in comments:
            meta, body = c.get("metadata") or {}, str(c.get("body") or "").strip()
            if meta.get("command") == "ask_agent":
                asked = answer_desk.ASKED.search(body.split("\n", 1)[0])
                if asked and asked["to"].lstrip("@").casefold() == str(recipient.get("name") or "").casefold():
                    latest = str(meta.get("decision_request_id") or "")
                    latest_matches = (latest == asked["rid"] and
                        normalized_question(body.partition("\n\n")[2], source) == question)
                    matching.pop(latest, None)
                    if latest_matches:
                        matching[latest] = str(c.get("id") or "")
                continue
            command, answered = str(meta.get("command") or ""), str(meta.get("answers") or "")
            payload = body
            if command == "answer_decision" and re.match(r"^(?:💬\s*)?\*\*Answer (?:to question|from\b)", body, re.I):
                head, sep, payload = body.partition("\n\n")
                if payload.startswith(">"):
                    quoted, sep, payload = payload.partition("\n\n")
                if not sep:
                    continue
            payload = payload.strip()
            author = c.get("author_id") or (c.get("author") or {}).get("id")
            if (author != recipient.get("id") or not payload or automation_comment(c) or payload.startswith("[runner]")
                    or command not in ("", "answer_decision") or (command == "answer_decision" and not answered)
                    or meta.get("wakes") is False
                    or re.match(r"^(?:(?:answer|ответ|решение)\s*:\s*)?(?:needs work|fyi|к сведению|"
                                r"принял|проверю|сделаю|проверяю|работаю|checking|working on|"
                                r"нужна (?:отдельная )?(?:карточка|рабочая сессия))\b", payload, re.I)):
                continue
            explicit = bool(re.match(r"^(?:answer|ответ|решение)\s*:", payload, re.I))
            if answered in matching or (not answered and latest_matches and latest in matching and (explicit
                    or c.get("parent_comment_id") == matching[latest])):
                result = c
        return result

    def _existing_answer(self, a: Attempt, task: dict, wait: dict, me: dict,
                         answer_card: dict | None = None) -> bool:
        """Reuse a proved answer on the source or a named open incident before asking anyone again.

        A typed request is answered through the exact recipient's client; an asker cannot certify its own
        answer. Without that client the normal desk/card path remains responsible for the open request.
        """
        if wait.get("settled"):
            return True
        if wait.get("request") or wait.get("delivered") or wait.get("delivering"):
            return False
        try:
            recipient = self._resolve_agent(wait["handle"], me)
            if not recipient or recipient.get("id") in (None, me.get("id")):
                return False
            source = self.mesh.task(a.task_id)
            source = source.get("task", source)
            workspace = str(source.get("workspace_id") or me.get("workspace_id") or "")
            if ((source.get("assignee_id") or (source.get("assignee") or {}).get("id")) != me.get("id")
                    or workspace != str(me.get("workspace_id") or "")):
                return False
            question = normalized_question(wait.get("question") or wait.get("note") or "", a.task_id)
            cards = [source]
            if answer_card is not None:
                if ("auto-incident" not in (answer_card.get("labels") or [])
                        or self.cats.category(answer_card) in ("done", "cancelled")
                        or (answer_card.get("assignee_id") or (answer_card.get("assignee") or {}).get("id")) != recipient["id"]
                        or str(answer_card.get("workspace_id") or workspace) != workspace
                        or answer_card.get("project_id") != source.get("project_id")):
                    return False
                cards = [answer_card]
            for card in cards:
                reply = self._answer_in(self.mesh.comments_all(card["id"]), question, recipient, a.task_id)
                if not reply:
                    continue
                ref = f"{self.mesh.base.removesuffix('/api/v1')}/t/{card['id']}?comment={reply['id']}"
                text = f"Already answered by {recipient.get('name')}: {ref}\n\n{reply['body']}"
                rid = str(wait.get("decision_request_id") or "")
                if rid:
                    ar = self.desk.recipient(recipient, workspace) if self.desk else None
                    if ar is None:
                        return False
                    try:
                        ar.mesh.answer_decision(rid, text,
                            comment_id=str(reply["id"]) if card["id"] == a.task_id else "")
                    except MeshError as e:
                        if e.status != 409:
                            raise
                        # A conflict can also mean cancelled/stale, not answered. Only the server's
                        # exact answer to this request on the source proves an already-completed ask.
                        comments = [c for c in self.mesh.comments_all(a.task_id)
                            if (c.get("metadata") or {}).get("command") == "ask_agent" or
                            ((c.get("metadata") or {}).get("command") == "answer_decision" and
                             str((c.get("metadata") or {}).get("answers") or "") == rid)]
                        confirmed = self._answer_in(comments, question, recipient, a.task_id)
                        if not confirmed:
                            return False
                        ref = f"{self.mesh.base.removesuffix('/api/v1')}/t/{a.task_id}?comment={confirmed['id']}"
                        text = f"Already answered by {recipient.get('name')}: {ref}\n\n{confirmed['body']}"
                wait.update(settled=text, recipient_id=recipient["id"], ask_filed=True)
                if self.store is not None:
                    self.store.event(a.id, "decision_existing_answer", f"#{card['id'][:8]} {reply['id']}")
                return True
        except MeshError as e:
            if e.status not in self.DEFINITE_REFUSALS:
                wait["fx"] = False
                return True                 # retry an incomplete read, do not file a duplicate meanwhile
        return False

    @staticmethod
    def _vcs_order_keys(text: str) -> set[tuple[str, str, str]]:
        """Exact GitLab MR / branch identities; a missing repository must be disambiguated later."""
        refs = set()
        for raw in _URL.findall(text):
            url = urlsplit(raw.rstrip(_URL_TRAILING))
            match = re.fullmatch(r"/(.+?)/-/(merge_requests|tree)/(.+)", unquote(url.path).rstrip("/"))
            if match:
                project, kind, value = match.groups()
                if kind == "tree" or value.isdigit():
                    refs.add(("mr" if kind == "merge_requests" else "branch",
                              f"{url.netloc.casefold()}/{project.casefold()}", value))
        for project, iid in re.findall(r"(?<![\w/.-])([\w.-]+(?:/[\w.-]+)+)?!(\d+)\b", text):
            refs.add(("mr", project.casefold(), iid))
        for branch in re.findall(r"\b(?:branch|ветк[аеуи])\s*(?:[:=]\s*)?[`\"']?([\w][\w./-]*)", text, re.I):
            refs.add(("branch", "", branch.rstrip(".,;")))
        return refs

    def _vcs_order_refs(self, a: Attempt, wait: dict, me: dict, recipient: dict) -> list[str] | None:
        """Find a unique owner card by VCS, reading only cards assigned to this recipient in this project."""
        wanted = self._vcs_order_keys(wait.get("question") or wait.get("note") or "")
        if not wanted:
            return []
        try:
            source = self.mesh.task(a.task_id)
            source = source.get("task", source)
            project = str(source.get("project_id") or "")
            workspace = str(source.get("workspace_id") or me.get("workspace_id") or "")
            if not project or workspace != str(me.get("workspace_id") or ""):
                return []
            source_keys = set().union(*(self._vcs_order_keys(str(link.get("url") or ""))
                for link in self.mesh.vcs_links(a.task_id) if link.get("link_type") != "reference"))
            cards = []
            for page in range(1, 101):
                out = self.mesh.request("GET", f"/projects/{project}/tasks", query={
                    "assignee_id": recipient["id"], "page": page, "page_size": 50})
                if not isinstance(out, dict) or not isinstance(out.get("items"), list):
                    raise MeshError(0, "unreadable recipient task list")
                try:
                    pages = int(out["total_pages"])
                except (KeyError, ValueError, TypeError):
                    raise MeshError(0, "unreadable recipient task pagination")
                if not 0 <= pages <= 100:
                    raise MeshError(0, "recipient task list exceeds page bound")
                cards.extend(out["items"])
                if page >= pages:
                    break
            else:
                raise MeshError(0, "recipient task list exceeds page bound")
            found = []
            for card in cards:
                if (card.get("id") == a.task_id or card.get("project_id") != project
                        or (card.get("assignee_id") or (card.get("assignee") or {}).get("id")) != recipient["id"]
                        or str(card.get("workspace_id") or workspace) != workspace
                        or self.cats.category(card) in ("done", "cancelled")):
                    continue
                keys = set().union(*(self._vcs_order_keys(str(link.get("url") or ""))
                    for link in self.mesh.vcs_links(card["id"]) if link.get("link_type") != "reference"))
                for kind, repo, value in wanted:
                    scoped = {k[1] for k in source_keys}
                    if not repo and len(scoped) > 1:
                        continue             # the asking card does not identify one repository
                    if any(k[0] == kind and k[2] == value and
                           (k[1] == repo or k[1].endswith("/" + repo) if repo else not scoped or k[1] in scoped)
                           for k in keys):
                        found.append(card["id"][:8])
                        break
            if len(set(found)) == 1:
                wait["vcs_order"] = True
                return found
            return []                       # no arbitrary choice between multiple owner cards
        except MeshError as e:
            if e.status not in self.DEFINITE_REFUSALS:
                self._order_unread(a, wait, f"recipient VCS cards: HTTP {e.status}")
                return None if not wait.get("order_checked") else []
            return []

    @staticmethod
    def _ordered_refs(note: str, own: str) -> list[str]:
        """Short ids of the cards a question names, in the order it names them, the asking task's own excluded."""
        out: list[str] = []
        for ref in re.findall(r"(?<![\w-])#([0-9a-f]{8})\b", (note or "").casefold()):
            if ref != own[:8].casefold() and ref not in out:
                out.append(ref)
        return out

    DEFINITE_REFUSALS = frozenset({400, 401, 403, 404, 409, 410, 422})   # a definite answer; any other may pass
    ORDER_LOOKUP_PASSES = 30                # passes an unread named card is read again (~10 min at a 20 s tick)

    # Mesh wait kinds a question is not delivered on: a registered observer (queue, stall, native) wakes on its
    # own event only, and a person's ask on the answer or the lifted gate. A gmail, receipt, lifecycle or recovery
    # wait does wake on a line-opening ``@<lane>`` (runner ``_wake_registered_on_address``), but Mesh records them
    # all as ``registered``, so a question to any of them takes a request card.
    ORDER_DEAF_WAITS = frozenset({"registered", "human", "result", "shared_result"})

    def _addressee_wait(self, task_id: str, agent_id: str) -> dict | None:
        """The addressee's declared wait on the card: the wait row, ``{}`` when it holds none (or the read was
        definitely refused), None when the read failed and may pass."""
        try:
            held = self.mesh.active_wait(task_id, agent_id)
        except MeshError as e:
            log.info("%s: wait read #%s for %s: HTTP %s", self.lane, task_id[:8], agent_id[:8], e.status)
            return {} if e.status in self.DEFINITE_REFUSALS else None
        return held if isinstance(held, dict) and held else {}

    def _order_unread(self, a: Attempt, wait: dict, why: str) -> bool:
        """A card the question names, or its addressee, could not be read (no answer, 429, 5xx): whether this is
        an order for the addressee's own card is not known, so no route is chosen on this pass. ``fx`` stays off
        and True keeps the question off the desk and off a request card; ``adopt`` reads again on the next pass.
        After ``ORDER_LOOKUP_PASSES`` passes it is taken as naming the addressee's card: never the desk (which
        does not take orders), a request card, which reaches the addressee whatever the card is."""
        tries = int(wait.get("order_unread") or 0) + 1
        if tries >= self.ORDER_LOOKUP_PASSES:
            wait.pop("order_unread", None)
            wait["order_checked"] = True
            wait.setdefault("names_addressee_card", "unread")
            log.warning("%s: #%s question names a card still unread after %d passes (%s): request card, not the "
                        "answer desk", self.lane, a.task8, tries, why)
            return False
        wait["order_unread"] = tries
        wait["fx"] = False
        (log.warning if tries == 1 else log.info)(
            "%s: #%s question names a card not read yet (%s): no route chosen, read again on the next pass",
            self.lane, a.task8, why)
        return True

    def _deliver_to_addressee_card(self, a: Attempt, wait: dict, me: dict, addressee: dict | None = None) -> bool:
        """A question that names a card of its addressee is an order to act there, not a question for its
        answer desk or a request card (a lead's go-ahead for a card waiting ``manual`` went to the desk, failed
        there, and the fallback request card sat blocked for hours). The first named card assigned to
        the addressee that is not closed and is in progress or holds a declared wait gets the question as an
        ``@addressee`` comment, written with this lane's key, so it wakes that card (a ``manual`` wait included).
        The Mesh request stays open: the addressee answers it with ``answer_decision`` and the asker wakes as on
        any answer. A named card of the addressee that is not live, or whose wait a comment does not end
        (``ORDER_DEAF_WAITS``), keeps the question off the desk (``names_addressee_card``): it goes to a request
        card. A named card that itself waits on another card is context and is passed over; named only such
        cards, the question takes the ordinary desk / request-card path. A read that failed and may pass chooses
        no route (``_order_unread``). True when the question was delivered or its route waits for a read."""
        if wait.get("delivered"):
            return True
        if wait.get("delivering"):
            return self._post_order(a, wait)    # an earlier POST may have landed: the same write again
        if wait.get("order_checked") or not wait.get("handle"):
            return False
        # Every named card is looked up, in order, until the first live card of the addressee: a cap would skip
        # that card when it is named after the cap and send the order to the desk. The walk runs once per
        # question (``order_checked``) and Mesh bounds a question's length, so the lookups are bounded too.
        refs = self._ordered_refs(wait.get("question") or wait.get("note") or "", a.task_id)
        if not refs and not self._vcs_order_keys(wait.get("question") or wait.get("note") or ""):
            wait["order_checked"] = True
            return False
        try:
            addressee = addressee or self._resolve_agent(wait["handle"], me)
        except MeshError as e:
            if e.status in self.DEFINITE_REFUSALS:
                return False                # the card path reads the addressee itself
            return self._order_unread(a, wait, f"addressee {wait['handle']}: HTTP {e.status}")
        if not addressee or addressee.get("id") in (me.get("id"), None):
            return False
        if not refs:
            refs = self._vcs_order_refs(a, wait, me, addressee)
            if refs is None:
                return True
        # A live card of the addressee found after an unread one is delivered at once: either reaches them.
        # A card of the addressee that itself waits on another card is named as context ("check #C"), not as
        # the card to act on: its session sleeps until that other card moves, so the question goes the
        # ordinary way (desk, then a request card). A card whose wait a comment does not end (``ORDER_DEAF_WAITS``)
        # cannot take it either: a request card. Otherwise a question naming such a card as context is
        # delivered there and lies unread.
        live: dict | None = None
        live_wait = ""
        unread: list[str] = []
        passed: list[str] = []
        name = addressee.get("name") or wait["handle"]
        for ref in refs:
            try:
                card = self.mesh.task_by_short(ref)
                card = card.get("task", card) if isinstance(card, dict) else {}
                assignee = card.get("assignee_id") or (card.get("assignee") or {}).get("id")
                if (not card.get("id") or assignee != addressee["id"]
                        or card.get("workspace_id") not in (None, "", me.get("workspace_id"))):
                    continue
                category = self.cats.category(card)
            except MeshError as e:
                log.info("%s: #%s question names #%s: lookup HTTP %s", self.lane, a.task8, ref, e.status)
                if e.status not in self.DEFINITE_REFUSALS:
                    unread.append(f"#{ref}: HTTP {e.status}")
                continue
            if category in ("done", "cancelled"):
                wait.setdefault("names_addressee_card", ref)
                continue
            labels = card.get("labels") or []
            if "auto-incident" in labels and self._existing_answer(a, {}, wait, me, card):
                return True
            if "no-runner" in labels:
                wait.setdefault("names_addressee_card", ref)
                passed.append(f"#{ref} held by label no-runner")
                continue
            held = self._addressee_wait(card["id"], addressee["id"])
            if held is None:
                wait.setdefault("names_addressee_card", ref)
                unread.append(f"#{ref}: wait read")
                continue
            kind = str(held.get("kind") or "")
            if kind == "card":
                target = str(held.get("target_task_id") or "")[:8] or "?"
                passed.append(f"#{ref} waits card #{target} (context, not the card to act on)")
                continue
            wait.setdefault("names_addressee_card", ref)
            if kind in self.ORDER_DEAF_WAITS:
                passed.append(f"#{ref} waits {kind}, which a comment does not end")
                continue
            if held or category == "in_progress":
                live, live_wait = card, str(held.get("id") or "")
                break
        if live is None and unread:
            return self._order_unread(a, wait, ", ".join(unread))
        wait.pop("order_unread", None)
        wait["order_checked"] = True
        if live is None:
            if passed:
                route = "request card" if wait.get("names_addressee_card") else "answer desk, then a request card"
                wait["order_passed"] = passed
                log.info("%s: #%s question to %s not delivered on a named card: %s; %s instead",
                         self.lane, a.task8, name, "; ".join(passed), route)
                if self.store is not None:
                    self.store.event(a.id, "decision_not_delivered", "; ".join(passed)[:200])
            return False
        rid = str(wait.get("decision_request_id") or "")
        short = live["id"][:8]
        question = "\n> ".join((wait.get("question") or wait.get("note") or "").strip().splitlines() or [""])
        answer = (f"When done, answer request `{rid}` with the Mesh command `answer_decision` (request_id `{rid}`): "
                  f"it writes the answer on #{a.task8} and resumes {self.lane}." if rid else
                  f"When done, answer with a comment on #{a.task8} (start it with `Answer:` or @-mention "
                  f"{self.lane}): that comment resumes {self.lane}.")
        match = "its MR or branch matches this card" if wait.get("vcs_order") else "it names this card"
        body = (f"@{name}, {self.lane} asks on #{a.task8} ({a.task_id}) for this card #{short}.\n\n"
                f"Question (verbatim):\n> {question}\n\n"
                f"Act on it here, on #{short}: {match}, so it is delivered here instead of an answer "
                f"desk or a request card. {answer}")
        wait["delivering"] = {"card": live["id"], "body": body, "key": f"order:{a.task_id}:{rid or a.id}",
                              "name": name, "recipient": addressee["id"], "addressee_wait": live_wait}
        return self._post_order(a, wait)

    def _post_order(self, a: Attempt, wait: dict) -> bool:
        """Write the comment ``_deliver_to_addressee_card`` prepared. A definite refusal (4xx) drops it: the
        request card path takes the question. Any other failure (no answer, 5xx) may have written it: the wait
        keeps the same body and Idempotency-Key and leaves ``fx`` off, so ``adopt`` writes it again (Mesh
        returns the comment it already has) and no request card is filed meanwhile. True unless refused."""
        pending = wait["delivering"]
        card, name, short = pending["card"], pending.get("name") or wait.get("handle"), pending["card"][:8]
        rid = str(wait.get("decision_request_id") or "")
        try:
            posted = self.mesh.add_comment(card, pending["body"], key=pending["key"])
        except MeshError as e:
            if e.status in self.DEFINITE_REFUSALS:
                wait.pop("delivering", None)
                log.warning("%s: #%s question to %s: delivery on #%s refused HTTP %s; request card path instead",
                            self.lane, a.task8, name, short, e.status)
                return False
            wait["fx"] = False
            log.warning("%s: #%s question to %s: delivery on #%s HTTP %s, outcome unknown; written again with "
                        "the same key on the next pass", self.lane, a.task8, name, short, e.status)
            return True
        wait.pop("delivering", None)
        wait["delivered"] = {"card": card, "comment": str((posted or {}).get("id") or ""), "at": iso(),
                             "addressee_wait": str(pending.get("addressee_wait") or "")}
        wait["recipient_id"] = pending.get("recipient") or wait.get("recipient_id")
        wait["ask_filed"] = True
        wait["fx"] = True
        if self.store is not None:
            self.store.event(a.id, "decision_delivered", f"#{short} {rid}".strip())
        log.info("%s: #%s question to %s delivered on its card #%s (request %s): no answer desk, no request card",
                 self.lane, a.task8, name, short, rid[:8] or "-")
        return True

    DELIVERED_UNHEARD_MINUTES = 30.0        # a delivered question still unanswered this long is checked once

    def watch_delivered(self, a: Attempt, wait: dict) -> None:
        """A question delivered on its addressee's card (``_post_order``) is answered from that card's session.
        Still unanswered ``DELIVERED_UNHEARD_MINUTES`` after the delivery, the wait the addressee holds there is
        read once: the same wait it held when the question was written means its session never woke for it.
        That is logged as a WARNING, recorded as the event ``decision_delivered_unheard`` and kept on the wait
        (``delivered.unheard``), where wait-cycle-watch reads it as a dead end (FleetWaitDeadEnd). A wait the
        addressee declared since then (``delivered.heard``) is a session that woke. Nothing is re-routed here:
        the question stays where it is, the signal makes it seen. A failed read is read again."""
        d = wait.get("delivered")
        if (not self.enabled or wait.get("kind") != "decision" or not isinstance(d, dict)
                or not d.get("addressee_wait") or d.get("heard") or d.get("unheard")):
            return
        at = parse_time(d.get("at"))
        if at is None or now() - at < dt.timedelta(minutes=self.DELIVERED_UNHEARD_MINUTES):
            return
        held = self._addressee_wait(str(d.get("card") or ""), str(wait.get("recipient_id") or ""))
        if held is None:
            return
        if str(held.get("id") or "") != str(d["addressee_wait"]):
            d["heard"] = iso()
            return
        minutes = int((now() - at).total_seconds() // 60)
        kind = str(held.get("kind") or "?")
        target = str(held.get("target_task_id") or "")[:8]
        d["unheard"] = iso()
        log.warning("%s: #%s question to %s delivered on #%s %d min ago is unanswered: the session there still "
                    "sleeps in the %s wait%s it held before the delivery", self.lane, a.task8,
                    wait.get("handle") or "?", str(d.get("card") or "")[:8], minutes, kind,
                    f" on #{target}" if target else "")
        if self.store is not None:
            self.store.event(a.id, "decision_delivered_unheard",
                             f"#{str(d.get('card') or '')[:8]} {kind}{(':' + target) if target else ''} {minutes}m")

    @staticmethod
    def _card_refs(note: str, own: str) -> set[str]:
        """Short ids of the cards a question names, the asking task's own excluded."""
        return set(re.findall(r"(?<![\w-])#([0-9a-f]{8})\b", (note or "").casefold())) - {own[:8].casefold()}

    def _counter_request(self, a: Attempt, addressee: dict, wait: dict, me: dict) -> tuple[str, dict] | None:
        """An open request ``addressee`` put to this lane that asks the same thing: the same question
        (``normalized_question``) or the same target card. (source task id, its record) or None."""
        if self.store is None:
            return None
        note = wait.get("note") or ""
        question = normalized_question(note, a.task_id)
        refs = self._card_refs(note, a.task_id)
        for source, record in sorted(self._marks().marked(DECISION_KEY).items()):
            if (source == a.task_id or record.get("state") != "open" or record.get("recipient") != me.get("id")
                    or str(record.get("lane") or "").casefold() != str(addressee.get("name") or "").casefold()
                    or not (record.get("request") or {}).get("id")):
                continue
            theirs = record.get("question") or ""
            if (question and normalized_question(theirs, source) == question) or (
                    refs & self._card_refs(theirs, source)):
                return source, record
        return None

    def _mirror(self, a: Attempt, addressee: dict, wait: dict, me: dict) -> bool:
        """The addressee already asked this lane the same thing: no request is filed. Both waits
        move to a ``card:`` target (the card both questions name, else the addressee's request,
        which this lane answers on its own session; the addressee's wait moves there too). True when this wait was converted."""
        found = self._counter_request(a, addressee, wait, me)
        if not found:
            return False
        source, record = found
        shared = sorted(self._card_refs(wait.get("note") or "", a.task_id)
                        & self._card_refs(record.get("question") or "", source))
        target = shared[0] if shared else record["request"]["id"][:8]
        wait.update(kind="card", target=target, mirror=source[:8])
        wait.pop("handle", None)
        self._add_edge(a, wait)
        for other in self.store.waiting_on_task(source):
            w = dict(other.wait or {})
            if other.task_id == source and w.get("kind") == "decision" and not w.get("mirror"):
                w.update(kind="card", target=target, mirror=a.task8)
                w.pop("handle", None)
                self._add_edge(other, w)
                self.store.update(other, wait=w)
        if self.store is not None:
            self.store.event(a.id, "decision_mirror", f"#{source[:8]} -> card:#{target}")
        log.info("%s: #%s decision to %s mirrors #%s: both wait on card:#%s, no request filed", self.lane,
                 a.task8, addressee.get("name"), source[:8], target)
        return True

    def _retire_decision_wait(self, request_id: str, source_id: str, recipient_id: str) -> None:
        """Before reopening a request, retire only its previous typed wait on this source.

        The addressee may run on another host: Mesh's durable receipt is the
        authority, never the local store or just a matching pair of cards.
        """
        edges = card_wait_reconcile.readable_outgoing(self.mesh.dependencies(request_id), request_id)
        if edges is None:
            log.warning("decision request #%s: preserve dependencies: unreadable edge set", request_id[:8])
            return
        for edge in edges:
            if edge["depends_on_task_id"] != source_id or edge["dependency_type"] != "blocks":
                continue
            owner = edge.get("owner_wait_id")
            if not owner or edge.get("owner_agent_id") != recipient_id:
                log.info("decision request #%s: preserve edge %s: no matching wait owner", request_id[:8],
                         edge["id"])
                continue
            try:
                receipt = self.mesh.wait_receipt(request_id, owner)
            except MeshError as e:
                if e.status not in (404, 410):
                    raise
                log.warning("decision request #%s: preserve edge %s: wait receipt unavailable",
                            request_id[:8], edge["id"])
                continue
            owned = card_wait_reconcile.owned_decision_wait(edge, receipt, request_id, source_id, recipient_id)
            if owned is None:
                log.info("decision request #%s: preserve edge %s: receipt does not prove ownership",
                         request_id[:8], edge["id"])
                continue
            try:
                self.mesh.delete_wait_dependency(request_id, *owned)
            except MeshError as e:
                if e.status not in (404, 409, 410):
                    raise
                log.info("decision request #%s: preserve changed/absent edge %s: HTTP %s",
                         request_id[:8], edge["id"], e.status)
                continue
            log.info("decision request #%s: retired previous wait edge %s", request_id[:8], edge["id"])

    def _reuse_decision(self, a: Attempt, task: dict, wait: dict, addressee: dict, key: str,
                        reuse: dict, ask: bool = False) -> bool:
        """Ask a question on the request this source already filed for ``addressee``: reopen it
        when closed (the assignee is kept), append the question as a comment, bind it to the
        wait. True when handled (done, or failed and left for a retry: ``fx`` cleared); False
        when that request cannot be reused (gone, reassigned, no todo status): file a new one.
        The same question is attached to it as it is (``_attach_identical``) unless ``ask``."""
        req = dict(reuse["request"])
        identical = self._identical(a.task_id, reuse, wait)
        try:
            card = self.mesh.task(req["id"])
            card = card.get("task", card) if isinstance(card, dict) else {}
            project_id = req.get("project_id") or card.get("project_id")
            assignee = card.get("assignee_id") or (card.get("assignee") or {}).get("id")
            if not project_id or assignee != addressee["id"]:
                return self._forget_request(a.task_id, addressee["id"])   # someone else holds it now
            if self._access_request(wait, addressee) != (ACCESS_REQUEST_LABEL in (card.get("labels") or [])):
                # A new operational request must enter ordinary workspace admission;
                # a retained metadata-only card keeps its original confinement.
                return self._forget_request(a.task_id, addressee["id"])
            req["project_id"] = project_id
            category = self.cats.category(card)
            reopened = category in ("done", "cancelled")
            answered = self._answered_history(reuse, category == "done")
            if identical and not (ask and category == "cancelled"):
                # an answered question is never asked again: no move, no comment on its request
                return self._attach_identical(a, wait, addressee, key, dict(reuse, answered=answered), req,
                                              closed=reopened, answered=category == "done")
            if reopened:
                todo = next((s["id"] for s in self.mesh.statuses(project_id) if s.get("category") == "todo"),
                            None)
                if not todo:
                    return False
                self._retire_decision_wait(req["id"], a.task_id, addressee["id"])
                blocker = self._held_request(req["id"])
                if blocker:
                    # a closed request still carrying a blocks edge from an earlier session would be
                    # reopened into "held: blocked by" and never started: file a new one
                    if self.store is not None:
                        self.store.event(a.id, "decision_request_held", f"#{req['id'][:8]} by #{blocker[:8]}")
                    log.info("%s: #%s decision request → %s: #%s not reused: held by a blocks edge on #%s",
                             self.lane, a.task8, addressee.get("name"), req["id"][:8], blocker[:8])
                    return self._forget_request(a.task_id, addressee["id"])
                self.mesh.move(req["id"], todo)     # idempotent: a retry after a failed comment repeats it
            asking = iso()
            posted = self.mesh.add_comment(req["id"], self._decision_ask(a, task, wait, addressee, again=True),
                                           key=f"decision-reask|{a.id}|{a.turns}")
        except MeshError as e:
            if e.status in (404, 410):
                return self._forget_request(a.task_id, addressee["id"])
            wait["fx"] = False              # adopt() retries on a later tick
            log.warning("%s: decision request #%s: reuse #%s: HTTP %s", self.lane, a.task8, req["id"][:8],
                        e.status)
            return True
        record = {"key": key, "recipient": addressee["id"], "lane": self.lane, "state": "open",
                  "request": req, "filed_at": reuse.get("filed_at"), "question": self._question_text(wait),
                  "asked_at": _asked_at(posted, asking), "reused": int(reuse.get("reused") or 0) + 1}
        if reuse.get("create_id"):
            record["create_id"] = reuse["create_id"]
        if answered:
            record["answered"] = answered
        self._save_decision(a.task_id, record)
        wait["request"] = dict(req)
        log.info("%s: #%s decision request → %s: #%s reused%s", self.lane, a.task8, addressee.get("name"),
                 req["id"][:8], " (reopened)" if reopened else "")
        return True

    def _held_request(self, request_id: str) -> str:
        """The card a closed request would be held behind once reopened: an unmet ``blocks`` edge left on
        it (a wait its addressee declared in a session that has ended, or a manual edge). '' when none,
        and when the answer is not a well-formed edge set (reused as before: a duplicate card is the worse
        failure). A failed read raises ``MeshError`` like ``_retire_decision_wait`` before it: the caller
        leaves the question for a later tick (``fx`` cleared), nothing is moved or filed."""
        edges = card_wait_reconcile.readable_outgoing(self.mesh.dependencies(request_id), request_id)
        for edge in edges or []:
            if edge["dependency_type"] == "blocks" and not edge["condition_satisfied"]:
                return edge["depends_on_task_id"]
        return ""

    def _attach_identical(self, a: Attempt, wait: dict, addressee: dict, key: str, reuse: dict, req: dict,
                          closed: bool, answered: bool = False) -> bool:
        """Bind a repeated question to the request that already carries it: no move, no comment.
        Reopening a request or commenting on it starts a new session for the addressee (measured:
        the same question minutes apart, each costing the addressee a fresh start to re-read the
        source and answer as before). The asker waits on the answer like any decision wait."""
        record = {"key": key, "recipient": addressee["id"], "lane": self.lane, "state": "open",
                  "request": req, "filed_at": reuse.get("filed_at"), "question": reuse.get("question"),
                  "asked_at": reuse.get("asked_at") or iso(), "reused": int(reuse.get("reused") or 0),
                  "attached": int(reuse.get("attached") or 0) + 1}
        if reuse.get("create_id"):
            record["create_id"] = reuse["create_id"]
        if reuse.get("answered"):
            record["answered"] = list(reuse["answered"])
        if closed:
            # nobody is asked again: a bounded re-check hands the question back to the asker
            # instead of a wait on a closed request that only a stray comment would end; the same
            # question declared after that re-check asks the addressee again only when the request
            # was closed without an answer (cancelled): an answered one is never reopened for it
            record["attached_closed"] = req["id"][:8]
            if answered:
                record["attached_answered"] = True
        self._save_decision(a.task_id, record)
        wait["request"] = dict(req)
        if closed:
            wait["attached_closed"] = req["id"][:8]
            if answered:
                wait["attached_answered"] = True
        if self.store is not None:
            self.store.event(a.id, "decision_attached", f"#{req['id'][:8]} {'closed' if closed else 'open'}")
        log.info("%s: #%s decision request → %s: #%s attached: the same question, not %s", self.lane, a.task8,
                 addressee.get("name"), req["id"][:8], "reopened" if closed else "asked again")
        return True

    def _decision_ask(self, a: Attempt, task: dict, wait: dict, addressee: dict, again: bool = False) -> str:
        """The question as the addressee reads it: in a new request's body, or (``again``) in
        a comment on the request it already has."""
        note = (wait.get("note") or "").strip()
        # A redirected recipient cannot answer the original recipient's typed request.
        rid = str(wait.get("decision_request_id") or "") if not wait.get("asked_handle") else ""
        typed_reply = (f"Use `answer_decision` with request_id `{rid}` to answer on #{a.task8} "
                       f"and resume {self.lane}. " if rid else "")
        if self._access_request(wait, addressee):
            reply = (f"Include the operation, its probe and the next step in your answer. {typed_reply}" if rid else
                     f"Report the operation, its probe and the next step ON TASK #{a.task8}; "
                     f"that comment resumes {self.lane}. "
                     + (f"Start it with `Answer:` (or @-mention {self.lane}). " if self.answer_marker else ""))
            return (f"@{addressee.get('name')}, {self.lane} requests an operation for task "
                    f"#{a.task8} «{task.get('title', '')}» ({a.task_id}).\n\n"
                    f"Operation (verbatim):\n> {note}\n\n"
                    "Execute it under your normal permissions and approval requirements. "
                    "This request grants no additional access or approval. "
                    f"{reply}"
                    f"Keep ownership of #{a.task8} with {self.lane}. This request closes automatically "
                    "when the answer arrives.")
        head = (f"@{addressee.get('name')}, {self.lane} asks again on task #{a.task8} "
                f"«{task.get('title', '')}» ({a.task_id}).\n" if again else
                f"@{addressee.get('name')}, {self.lane} is waiting for your decision on task "
                f"#{a.task8} «{task.get('title', '')}» ({a.task_id}).\n")
        reply = (typed_reply or f"Answer with a comment ON TASK #{a.task8}: that comment resumes {self.lane}. "
                 + (f"Start it with `Answer:` (or @-mention {self.lane}): a progress note without either "
                    f"does not resume {self.lane}. " if self.answer_marker else ""))
        return (head
                + (f"It was put to @{wait['asked_handle']} and comes to you instead: {wait['redirected']}.\n"
                   if wait.get("asked_handle") else "") + "\n"
                f"Question (verbatim):\n> {wait.get('line') or note}\n\n"
                f"{reply}"
                f"Do not take #{a.task8} yourself. This request is closed automatically "
                f"once the answer arrives.")

    def _decision_fields(self, a: Attempt, task: dict, wait: dict, addressee: dict, key: str,
                         create_id: str) -> dict:
        """The decision card for a wait. ``create_id`` is a per-create marker in the
        description so a create whose response was lost can be found again; the key
        alone repeats for every question put to the same recipient."""
        note = (wait.get("note") or "").strip()
        todo = next((s["id"] for s in self.mesh.statuses(task["project_id"])
                     if s.get("category") == "todo"), None)
        short = note if len(note) <= 80 else note[:79].rstrip() + "…"
        body = (f"[runner decision-request:{a.id}]\n[runner decision-key:{key}]\n"
                f"[runner decision-create:{create_id}]\n" + self._decision_ask(a, task, wait, addressee))
        access = self._access_request(wait, addressee)
        prefix = "access" if access else "decision"
        fields = {"title": f"[{prefix}] {short or 'decision needed'} (#{a.task8})", "description": body,
                  "assignee_id": addressee["id"], "assignee_type": "agent", "priority": "high",
                  "labels": list(ACCESS_LABELS if access else DECISION_LABELS)}
        # Scope uses the resolved identity, never a handle or the source lane.
        if not access and addressee["id"] in self._decision_metadata_recipients:
            fields["labels"].append("runner:metadata-only")
        if todo:
            fields["status_id"] = todo
        return fields

    def _close_decision(self, wait: dict, why: str, *, task_id: str = "", record: dict | None = None) -> None:
        req = wait["request"]
        blocked = self._close_blocked_get(req["id"])
        card: dict = {}
        try:
            card = self.mesh.task(req["id"])
            card = card.get("task", card)
            if self.cats.category(card) not in ("done", "cancelled"):
                if blocked and not self._close_retry_due(blocked, card):
                    return              # still behind a gate: no write until the card changes
                if card.get("human_gate"):
                    return
                if card.get("checked_out_by"):
                    # The addressee's turn on the request is still running. Closing the card under its
                    # live checkout makes its next heartbeat fail and the turn is killed. Its
                    # own outcome moves the card; this close is tried again on a later pass.
                    return
                done = next((s["id"] for s in self.mesh.statuses(req["project_id"]) if s.get("category") == "done"),
                            None)
                if not done:
                    return
                terminal = why == queue_cleanup.TERMINAL_REASON
                if terminal and (card.get("version") is None or not card.get("status_id")):
                    return
                # Without a durable legacy identity an optional comment cannot
                # be retried safely. Status closure still has an observable result.
                if record is not None and not record.get("close_comment_attempted"):
                    # Persist intent before POST: a crash or lost response must
                    # never repeat the comment. The move remains retryable.
                    # This is at-most-once attempt, not guaranteed delivery;
                    # the terminal card status is the authoritative receipt.
                    record["close_comment_attempted"] = True
                    self._save_decision(task_id, record)
                    reason = queue_cleanup.source_reason(self.mesh, task_id) if terminal else why
                    self.mesh.add_comment(req["id"], f"[runner] closed: {reason}", key=f"request-closed|{req['id']}")
                if terminal:
                    self.mesh.move(req["id"], done, expected_version=card["version"],
                                   expected_status_id=card["status_id"])
                else:
                    self.mesh.move(req["id"], done)
            wait.pop("request", None)
            if blocked:
                self._close_blocked_set(req["id"], None)
                log.info("%s: close decision request #%s: closed, %s no longer blocks it (blocked since %s)",
                         self.lane, req["id"][:8], CLOSE_GATE_NAMES[_blocked_gate(blocked)],
                         blocked.get("since") or "?")
        except MeshError as e:
            gate = _close_refusal_gate(e)
            if e.status in (404, 410):
                wait.pop("request", None)
                if blocked:
                    self._close_blocked_set(req["id"], None)
            elif gate:
                self._close_blocked_hold(req["id"], card, blocked, e, gate)
            else:
                log.warning("%s: close decision request #%s: %s", self.lane, req["id"][:8], e)

    # ------------------------------------------------------------- gate-refused close
    def _close_blocked_get(self, request_id: str) -> dict:
        if self.store is None:
            return self._close_blocked.get(request_id) or {}
        return self._marks().get(CLOSE_BLOCKED_KEY, request_id)

    def _close_blocked_set(self, request_id: str, value: dict | None) -> None:
        if self.store is None:
            if value:
                self._close_blocked[request_id] = value
            else:
                self._close_blocked.pop(request_id, None)
            return
        mark_store = self._marks()
        if value:
            mark_store.set(CLOSE_BLOCKED_KEY, value, request_id)
        else:
            mark_store.clear(CLOSE_BLOCKED_KEY, request_id)

    @staticmethod
    def _close_retry_due(blocked: dict, card: dict) -> bool:
        """A gate-refused close is tried again once the card changed (the gate may be
        answered or cleared, the linked merge request merged or unlinked), or after
        CLOSE_BLOCKED_RETRY in any case."""
        if str(card.get("updated_at") or "") != str(blocked.get("updated_at") or ""):
            return True
        tried = parse_time(blocked.get("at"))
        return tried is None or now() - tried >= CLOSE_BLOCKED_RETRY

    def _close_blocked_hold(self, request_id: str, card: dict, blocked: dict, err: MeshError,
                            gate: str = "human_gate") -> None:
        """Remember that Mesh refused this close behind a gate (a person's sign-off, or the
        delivery gate while a linked merge request is open), keyed to the card's current
        ``updated_at``, so the next passes do not repeat the write. One warning per hold;
        a refusal by a different gate than the remembered one warns again."""
        try:
            fresh = self.mesh.task(request_id)    # the refused write or our comment may have moved it
            card = fresh.get("task", fresh)
        except MeshError:
            pass
        self._close_blocked_set(request_id, {"at": iso(), "since": blocked.get("since") or iso(),
                                             "updated_at": str(card.get("updated_at") or ""), "gate": gate})
        if not blocked or _blocked_gate(blocked) != gate:
            log.warning("%s: close decision request #%s: %s, retrying when the card changes or every %dh: %s",
                        self.lane, request_id[:8], CLOSE_GATE_WAITS[gate],
                        CLOSE_BLOCKED_RETRY.total_seconds() // 3600, err)


# Gates that refuse closing a decision request until its card changes, as named in the log.
CLOSE_GATE_NAMES = {"human_gate": "human gate", "delivery": "delivery gate"}
CLOSE_GATE_WAITS = {"human_gate": "awaiting human sign-off",
                    "delivery": "Mesh refuses done, linked merge request not merged or evidence missing"}


def _blocked_gate(blocked: dict) -> str:
    """The gate a hold mark records; a mark written before the gate was recorded is a human gate."""
    gate = str(blocked.get("gate") or "human_gate")
    return gate if gate in CLOSE_GATE_NAMES else "human_gate"


def _close_refusal_gate(err: MeshError) -> str:
    """Name the gate behind a refused close, or "" for an error a later pass may not repeat."""
    if _human_gate_refusal(err):
        return "human_gate"
    if _delivery_gate_refusal(err):
        return "delivery"
    return ""


def _delivery_gate_refusal(err: MeshError) -> bool:
    """Mesh refused done for missing delivery evidence, usually a linked merge request that is
    not merged yet (``done_evidence_required``). Only the card changing can lift it."""
    if err.status != 422:
        return False
    body = err.body if isinstance(err.body, dict) else {}
    if DONE_EVIDENCE_CODE in (str(body.get("code") or ""), str(body.get("error_code") or "")):
        return True
    text = f"{err} {json.dumps(err.body, default=str) if err.body is not None else ''}".casefold()
    return DONE_EVIDENCE_CODE in text or any(marker in text for marker in DONE_EVIDENCE_MARKERS)


DONE_EVIDENCE_CODE = "done_evidence_required"
# Mesh's done-evidence messages, for a refusal whose body carries no code.
DONE_EVIDENCE_MARKERS = ("is not merged (", "has no recorded merge status", "done requires evidence")


def _human_gate_refusal(err: MeshError) -> bool:
    """Mesh refused a write because the task awaits a person's sign-off (human_gate)."""
    if err.status != 422:
        return False
    text = f"{err} {json.dumps(err.body, default=str) if err.body is not None else ''}".casefold()
    return "human_gate" in text or "human sign-off" in text or "human gate" in text
