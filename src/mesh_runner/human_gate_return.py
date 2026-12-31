"""Deliver a returned blocking ask to its saved work attempt."""

from .mesh import MeshError
from .selection import parse_time
from .wake import is_foreign, is_human_comment

MARK = "human_gate_return"


def open_marker(task, agent_id):
    info = task.get("human_gate_info")
    if (agent_id and task.get("human_gate") is True and isinstance(info, dict)
            and task.get("assignee_id") == info.get("owner_agent_id") == agent_id
            and info.get("clear_path") == "withdraw_marker"
            and info.get("decision_pending") is False):
        return str(info.get("marker_comment_id") or "")
    return ""


def observe(runner, attempt, task, wait, comments):
    """Return the unhandled producer comment for the current gate marker, if any."""
    cfg = runner.cfg
    agent = runner.agent
    if (not cfg.human_gate_return_author_id or not cfg.human_gate_return_prefix
            or agent.policy.human_gate or agent.gate_owner_admission or not agent.start_gate_command
            or attempt.mode != "work" or not attempt.session_id or wait.get("kind") != "blocking"):
        return None
    marker = open_marker(task, runner.agent_id)
    since = parse_time(wait.get("since"))
    ref = wait.get("human_gate_ref") or ""
    if not marker or not since or (ref.startswith("comment:") and ref != f"comment:{marker}"):
        return None
    saved = runner.store.mark(agent.name, attempt.task_id, MARK)
    if saved and saved[0].partition("|")[0] == marker:
        return None
    if not any(row.get("id") == marker for row in comments):
        marker_at = parse_time(task["human_gate_info"].get("marker_created_at"))
        comments = (runner.mesh.comments_since(attempt.task_id, marker_at.isoformat()) if marker_at
                    else runner.mesh.comments(attempt.task_id, limit=200))
    at_marker = next((row for row in comments if row.get("id") == marker), None)
    if not at_marker or at_marker.get("author_id") != runner.agent_id:
        return None
    marker_at = parse_time(at_marker.get("created_at"))
    if not marker_at:
        return None

    # Compare timestamps independently of API order. A newer note by the
    # owner acknowledges the return, regardless of other follow-up comments.
    cutoff = max(marker_at, since)
    owner_at = return_at = cutoff
    pending = None
    for row in comments:
        at = parse_time(row.get("created_at"))
        if not at or at <= cutoff:
            continue
        if row.get("author_id") == runner.agent_id:
            owner_at = max(owner_at, at)
        elif (at > return_at and row.get("author_id") == cfg.human_gate_return_author_id
              and row.get("author_type") == "agent"
              and row.get("id") and is_foreign(row, runner.agent_id)
              and str(row.get("body") or "").lstrip().startswith(cfg.human_gate_return_prefix)):
            pending = row
            return_at = at
    return (marker, pending) if return_at > owner_at else None


def hold(runner, task_id, mode, attempt):
    """Allow the pending resume to retry before launch, then fence the same gate."""
    if mode != "work":
        return False
    saved = runner.store.mark(runner.agent.name, task_id, MARK)
    if not saved:
        return False
    marker, _, attempt_id, turns, returned_at = saved[0].split("|", 4)
    try:
        task = runner._task(task_id)
    except MeshError:
        return True
    if task is None:
        return True
    if task.get("human_gate") is False:
        return False
    info = task.get("human_gate_info")
    if not isinstance(info, dict):
        return True
    if info.get("decision_pending") is True:
        return False
    if not info.get("marker_comment_id"):
        return True
    pending = bool(attempt and attempt.wait.get(MARK) == marker and attempt.id == attempt_id
                   and str(attempt.turns) == turns)
    live = open_marker(task, runner.agent_id)
    if pending:
        return live != marker
    if live != marker:
        return False

    # A later human reply is a separate event. The external gate still decides admission.
    cutoff = parse_time(returned_at)
    if cutoff is None:
        return True
    try:
        comments = runner.mesh.comments_since(task_id, cutoff.isoformat())
    except MeshError:
        return True
    for row in comments:
        at = parse_time(row.get("created_at"))
        if at and at > cutoff and is_human_comment(row) and is_foreign(row, runner.agent_id):
            return False
    return True
