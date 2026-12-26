"""One fixed PRE-CHANGE recovery turn, authorized by the operator's start gate."""

import logging
import re

from . import store
from .mesh import MeshError
from .selection import parse_time

log = logging.getLogger(__name__)

TASK = "d5715f45-5996-4108-8c7a-0683c638f881"
ACTOR = "0fcc6674-de25-44f9-bb06-7617e4640dce"
OWNER = "3c1ead8e-a9e0-4583-a014-cdf2a1fd1159"
LANE = "common-reviewer-claude"
NOTE = "PRE-CHANGE: intermediate typed handback. Return to the original reviewer for the final review."
CHECK = "prechange-handoff-check"
KEY = "PRECHANGE_HANDOFF_SHA256"
MARK = "prechange_handoff_v1"


def eligible(r, task_id, mode, phase):
    return (task_id == TASK and mode == "work" and phase in ("reserve", CHECK)
            and r.agent.name == LANE and r.agent_id == ACTOR)


def gate_reply(r, phase, task_id, mode, attempt, prior, out, err):
    """Parse the raw reply before the general KV parser can discard duplicates."""
    scoped = eligible(r, task_id, mode, phase)
    if phase != CHECK and "PRECHANGE_HANDOFF" not in out.upper():
        if scoped:
            # The subsequent ordinary review has a real PRE-CHANGE reservation.
            fields = r._kv(out)
            if not all(fields.get(k) for k in ("RES_PRECHANGE_PROFILE", "RES_PRECHANGE_HARNESS",
                                               "RES_PRECHANGE_DIGEST", "RES_ID")):
                return "missing PRE-CHANGE reservation", fields
            claim = r.store.mark(LANE, TASK, MARK)
            if claim:
                previous = r.store.get(claim[0])
                if not previous or previous.state != "completed":
                    return "unconfirmed PRE-CHANGE handoff", fields
                try:
                    rows = r.mesh.turn_outcomes(TASK, limit=2)
                    if not (len(rows) == 2 and rows[0].get("id") and rows[0].get("task_id") == TASK
                            and rows[0].get("agent_id") == OWNER and rows[0].get("kind") == "handoff"
                            and rows[0].get("session_id") and rows[0].get("turn_id")
                            and matches(rows[1], previous)):
                        return "missing PRE-CHANGE return handoff", fields
                except (MeshError, OSError, ValueError, TypeError, AttributeError):
                    return "PRE-CHANGE handoff history unavailable", fields
        return None
    match = re.fullmatch(KEY + r"=([0-9a-f]{64})\n?", out)
    if scoped and match and not err:
        receipt = {KEY: match[1]}
        if phase == "reserve" and attempt is None and not prior and not r.store.mark(LANE, TASK, MARK):
            return "", receipt
        if phase == CHECK and attempt is not None and prior == receipt:
            return "", receipt
    return "invalid PRE-CHANGE handoff receipt", {}


def live(r, a):
    co = a.checkout
    if (not co.get("token") or co.get("session_id") != a.id or not co.get("request_id")
            or type(co.get("generation")) is not int or co["generation"] <= 0):
        return False
    actor = r.mesh.me()
    if actor.get("agent", actor).get("id") != ACTOR:
        return False
    if r.mesh.vcs_links_for_checkout(TASK) != ([], True):
        return False
    task = r._task(TASK)
    if not task or task.get("id") != TASK or not r._still_ours(task, "work"):
        return False
    current = r.store.get(a.id)
    if not current or current.state != "starting" or current.checkout != co or r.paused():
        return False
    expiry = parse_time(task.get("checkout_expires") or task.get("checkout_expires_at"))
    return (task.get("assignee_id") == ACTOR and task.get("assignee_type") == "agent"
            and not task.get("human_gate") and not task.get("start_after")
            and task.get("checked_out_by") == ACTOR and task.get("checkout_session_id") == a.id
            and type(task.get("checkout_generation")) is int
            and task["checkout_generation"] == co["generation"]
            and task.get("checkout_request_id") == co["request_id"]
            and expiry is not None and expiry > store.now())


def matches(row, a):
    return bool(row.get("id") and row.get("task_id") == TASK and row.get("agent_id") == ACTOR
            and row.get("kind") == "handoff" and row.get("note") == NOTE
            and row.get("session_id") == a.id and row.get("turn_id") == a.id)


def confirmed(r, a):
    rows = r.mesh.turn_outcomes(TASK)
    if not rows or not matches(rows[0], a):
        return False
    task = r._task(TASK)
    return bool(task and task.get("id") == TASK and task.get("assignee_type") == "agent"
                and task.get("assignee_id") == OWNER and not task.get("checked_out_by"))


def finish(r, a, success):
    if success:
        # Mesh releases the checkout in the same transaction as the outcome.
        r.life.to_completed(a, expect="starting", checkout={}, note="PRE-CHANGE handoff confirmed")
    else:
        pending = r._pending_checkout(a)
        if not a.checkout.get("token") and pending and pending[0] == a.id:
            # Recover a lost checkout response solely to return the same lease.
            if not r._acquire(a, replay_only=True) and r._pending_checkout(a) == pending:
                return
        r._release_checkout(a)
        r.life.to_aborted(a, expect="starting", note="PRE-CHANGE handoff refused or unconfirmed")


def start(r, a, receipt):
    """Spend the turn before checkout. A restart can reconcile it, never resend it."""
    if not r.store.add_mark(LANE, TASK, MARK, a.id):
        r.life.to_aborted(a, note="PRE-CHANGE handoff already claimed")
        return False
    success = False
    try:
        if not r._acquire(a, fresh_once=True):
            return False
        reason, checked = r._gate(CHECK, TASK, "work", a, receipt)
        if reason or checked != receipt or not live(r, a):
            return False
        try:
            r.mesh.handoff(TASK, OWNER, NOTE, a.checkout, turn_id=a.id)
        except (MeshError, OSError, ValueError):
            # A missing or malformed response says nothing about the transaction.
            pass
        success = confirmed(r, a)
        return success
    except (MeshError, OSError, ValueError, TypeError, AttributeError):
        log.warning("PRE-CHANGE handoff could not be verified")
        return False
    finally:
        finish(r, a, success)


def reconcile(r):
    """Only an interrupted, locally claimed turn can be recovered here."""
    if r.agent.name != LANE:
        return
    claim = r.store.mark(LANE, TASK, MARK)
    if not claim:
        return
    a = r.store.get(claim[0])
    if not a or a.state != "starting" or a.agent != LANE or a.task_id != TASK:
        return
    if r.agent_id != ACTOR:
        return
    try:
        success = confirmed(r, a)
    except (MeshError, OSError, ValueError, TypeError, AttributeError):
        success = False
    finish(r, a, success)
