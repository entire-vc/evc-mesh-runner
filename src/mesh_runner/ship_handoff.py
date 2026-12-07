"""Evidence and GitLab target selection for a merge wait after independent review."""
from __future__ import annotations

import datetime as dt
import re

from . import repo_requirements
from .mesh import MeshError
from .selection import parse_time
from .store import Attempt
from .wake import gitlab_mr_targets


def latest(
    mesh, task_id: str, review: Attempt, reviewer: str, clock_slack: dt.timedelta,
) -> tuple[dict, dt.datetime, dt.datetime] | None:
    """Match the latest completed independent review attempt to its typed Mesh handoff."""
    try:
        rows = mesh.turn_outcomes(task_id, limit=1)
    except (MeshError, OSError):
        return None
    row = rows[0] if rows else {}
    if (row.get("kind") != "handoff" or row.get("task_id") != task_id
            or row.get("agent_id") != reviewer or not row.get("id")):
        return None
    began, ended = parse_time(review.created_at), parse_time(review.updated_at)
    handed_at = parse_time(row.get("created_at"))
    if not (began and ended and handed_at and began - clock_slack <= handed_at <= ended + clock_slack):
        return None
    return row, began, handed_at


def to_author(author_name: str, handoff: dict, handed_at: dt.datetime, comments: list[dict]) -> bool:
    # Mesh's typed outcome identifies the reviewer. Its transaction creates the comment naming
    # the recipient. The current assignee alone cannot tell who actually received the handoff.
    to = f"Handed over to {author_name}.".casefold()
    for comment in comments:
        receipt = (comment.get("metadata") or {}).get("typed_outcome") or {}
        if (receipt.get("kind") == "handoff" and receipt.get("outcome_id") == handoff["id"]
                and comment.get("author_id") == handoff["agent_id"]
                and parse_time(comment.get("created_at")) == handed_at
                and (comment.get("body") or "").partition("\n")[0].casefold() == to):
            return True
    return False


def repo_allowed(mesh, base_url: str, lane_repos, access, task_id: str, target: str) -> bool:
    try:
        links = mesh.vcs_links(task_id)
    except (MeshError, OSError):
        return False
    typed = [link for link in links if str(link.get("link_type", "")).lower() in repo_requirements.MR_TYPES
             and str(link.get("status") or "").lower() not in repo_requirements.TERMINAL_STATUSES]
    if target not in gitlab_mr_targets(typed, base_url):
        return False
    return repo_requirements.check(typed, base_url, agent_repos=list(lane_repos),
                                   config_only=True, access=access).reason == repo_requirements.OK


def author_push(
    gitlab, username: str | None, project: str, mr: dict, head: str, review_started_at: dt.datetime,
) -> int | None:
    """Authenticate the external change through a push to the MR branch before review began."""
    author = mr.get("author") or {}
    expected = (username or "").casefold()
    project_id, branch = mr.get("source_project_id"), mr.get("source_branch")
    if (not project_id or project_id != mr.get("target_project_id") or not branch or not author.get("id")
            or not expected or str(author.get("username") or "").casefold() != expected):
        return None
    try:
        event = gitlab.latest_branch_push(project, branch) or {}
    except (OSError, ValueError):
        return None
    pushed_at = parse_time(event.get("created_at"))
    if (event.get("project_id") == project_id and event.get("author_id") == author["id"]
            and str((event.get("author") or {}).get("username") or "").casefold() == expected
            and (event.get("push_data") or {}).get("commit_to") == head
            and pushed_at and pushed_at < review_started_at):
        return event.get("id")
    return None


def merge_target(mesh, base_url: str, read_mr, task_id: str, sha: str) -> tuple[str, int, str, dict] | None:
    """Return the card's only open, non-draft GitLab MR when its HEAD matches the verdict."""
    links = mesh.vcs_links(task_id)
    found = []
    for target in gitlab_mr_targets(links, base_url):
        row = read_mr(target)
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
    return project, int(iid), head, row
